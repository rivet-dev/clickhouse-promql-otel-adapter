//! ClickHouse SQL for compiled plan leaves.
//!
//! Every statement reads one cluster's rows: `scope` is the only builder of a
//! leaf's `WHERE`, and it always begins with the `{project:String}` predicate.
//! Literal label names and values are quoted with `quote`; the only
//! placeholders are `{project:String}`, `{from:UInt32}`, `{to:UInt32}`,
//! `{query_from:UInt32}` and `{step:UInt32}`.
use promql_parser::label::{MatchOp, Matcher};

use std::time::Duration;

use super::AggregateFunction;

/// The most series one leaf may return before the statement fails.
pub const MAX_SERIES_PER_LEAF: u32 = 1_000;

/// The message a leaf fails with when it selects more than
/// `MAX_SERIES_PER_LEAF` series.
pub const SERIES_LIMIT_ERROR: &str = "rivet_series_limit";

/// The step a sample belongs to, labelled by its end on the grid from
/// `{from}`: step `t` holds the samples in `(t - step, t]`, as a Prometheus
/// evaluation at `t` sees them. Sub-second precision decides boundary samples.
const BUCKET: &str = "toUInt32({from:UInt32} + {step:UInt32} * ceil((toUnixTimestamp64Nano(toDateTime64(TimeUnix, 9)) - toInt64({from:UInt32}) * 1000000000) / ({step:UInt32} * 1000000000)))";

/// A series' identity within one table. `MetricName` is left out: the
/// names one leaf reads in a table are one metric stored with and without
/// `_total`, whose samples continue one series.
const SERIES: &str = "cityHash64(ResourceAttributes['service.name'], ResourceAttributes['service.instance.id'], Attributes)";

/// `SERIES` across the branches of a union, which carry their table in
/// `SourceTable`.
const UNION_SERIES: &str = "cityHash64(SourceTable, ResourceAttributes['service.name'], ResourceAttributes['service.instance.id'], Attributes)";

const PREVIOUS: &str =
    "OVER (PARTITION BY series ORDER BY TimeUnix ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)";

const PREVIOUS_WITH_BOUNDS: &str =
    "OVER (PARTITION BY series, bounds ORDER BY TimeUnix ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)";

/// A series' Prometheus labels, for a row grouped by series: `job` and
/// `instance` from the resource, then the attributes, without empty values.
const STEP_LABELS: &str = "mapFilter((k, v) -> v != '', mapUpdate(map('job', any(ResourceAttributes['service.name']), 'instance', any(ResourceAttributes['service.instance.id'])), any(Attributes)))";

/// Prometheus's lookback. A counter sample further than this after the one
/// before it starts a new series and adds no growth, so a step's value never
/// depends on how far back the query reads.
const LOOKBACK_SECONDS: u32 = 300;
const SAMPLE_NANOS: &str = "toUnixTimestamp64Nano(toDateTime64(TimeUnix, 9))";
const PREVIOUS_NANOS: &str = "toUnixTimestamp64Nano(toDateTime64(before_at, 9))";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Table {
    Gauge,
    Sum,
    Histogram,
}

impl Table {
    fn name(self) -> &'static str {
        match self {
            Table::Gauge => "otel_metrics_gauge",
            Table::Sum => "otel_metrics_sum",
            Table::Histogram => "otel_metrics_histogram",
        }
    }
}

/// A table a leaf reads, the stored `MetricName`s it may hold the series
/// under and the column holding its samples.
#[derive(Debug, Clone, PartialEq)]
pub struct Source {
    pub table: Table,
    pub names: Vec<String>,
    pub column: Column,
}

/// What a leaf computes for each series in each step bucket.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reading {
    /// The last sample.
    Last,
    Max,
    Min,
    Avg,
    /// How often the value changed from the sample before it.
    Changes,
    /// The least-squares slope per second.
    Deriv,
    /// The reset-aware growth of a counter, per second when `per_second`.
    Growth {
        per_second: bool,
    },
    /// The reset-aware growth of every histogram bucket.
    Buckets {
        per_second: bool,
    },
}

/// A source's sample column. Bucket readings ignore it and read
/// `BucketCounts`.
#[derive(Debug, Clone, PartialEq)]
pub enum Column {
    Value,
    Count,
    Sum,
    /// One classic histogram bucket: the cumulative count of observations at
    /// most `bound`, read from the series whose `ExplicitBounds` contain it.
    /// `le` is the matcher's text, kept as the series' `le` label.
    Bucket {
        bound: f64,
        le: String,
    },
}

impl Column {
    fn expr(&self) -> String {
        match self {
            Column::Value => "Value".to_owned(),
            Column::Count => "Count".to_owned(),
            Column::Sum => "Sum".to_owned(),
            Column::Bucket { bound, .. } => format!(
                "arraySum(arraySlice(BucketCounts, 1, indexOf(ExplicitBounds, {})))",
                float_literal(*bound)
            ),
        }
    }

    /// The series' Prometheus labels, which a single bucket extends by `le`.
    fn step_labels(&self) -> String {
        match self {
            Column::Bucket { le, .. } => {
                format!("mapUpdate({STEP_LABELS}, map('le', {}))", quote(le))
            }
            Column::Value | Column::Count | Column::Sum => STEP_LABELS.to_owned(),
        }
    }

    /// A predicate keeping the rows this column can be read from.
    fn term(&self) -> Option<String> {
        match self {
            Column::Bucket { bound, .. } => {
                Some(format!("has(ExplicitBounds, {})", float_literal(*bound)))
            }
            Column::Value | Column::Count | Column::Sum => None,
        }
    }
}

/// A finite `f64` as a ClickHouse `Float64` literal.
fn float_literal(value: f64) -> String {
    format!("toFloat64({value:?})")
}

/// An aggregation folded into a leaf, so the leaf returns one series per group
/// instead of every selected series.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Grouping {
    pub function: AggregateFunction,
    pub by: Vec<String>,
}

/// Builds one leaf's statement. `sources` are the tables that may hold the
/// series; several sources are read as one, each projecting its column as
/// `Value`, which bucket readings do not support. `metric` is the selector's
/// metric name, which a `Last` reading keeps as `__name__` for grouping.
pub fn leaf(
    sources: &[Source],
    matchers: &[Matcher],
    metric: &str,
    reading: Reading,
    grouping: Option<&Grouping>,
    fixed_range: Option<Duration>,
) -> String {
    // A `Last` reading needs the markers to see that its step ends stale.
    let markers = match reading {
        Reading::Last => Markers::Keep,
        _ => Markers::Skip,
    };
    let (source, series, column) = match sources {
        [source] => (
            format!(
                "{}\n\tWHERE {}",
                source.table.name(),
                scope(
                    &source.names,
                    &source.column,
                    matchers,
                    markers,
                    fixed_range
                )
            ),
            SERIES,
            source.column.clone(),
        ),
        sources => {
            let branches = sources
                .iter()
                .map(|source| {
                    let value = match &source.column {
                        Column::Value => "Value".to_owned(),
                        column => format!("toFloat64({}) AS Value", column.expr()),
                    };
                    format!(
                        "SELECT {} AS SourceTable, ResourceAttributes, Attributes, TimeUnix, Flags, {value}\n\t\tFROM {}\n\t\tWHERE {}",
                        quote(source.table.name()),
                        source.table.name(),
                        scope(&source.names, &source.column, matchers, markers, fixed_range)
                            .replace("\n\t\t", "\n\t\t\t")
                    )
                })
                .collect::<Vec<_>>()
                .join("\n\t\tUNION ALL\n\t\t");
            (
                format!("(\n\t\t{branches}\n\t)"),
                UNION_SERIES,
                Column::Value,
            )
        }
    };
    let labels = match grouping {
        None => "all_labels".to_owned(),
        Some(grouping) => {
            let metric = match reading {
                Reading::Last => Some(metric),
                _ => None,
            };
            group_labels(&grouping.by, metric)
        }
    };
    let rows = indent(
        &series_rows(&source, series, &column, reading, &labels, fixed_range),
        1,
    );
    let columns = match reading {
        Reading::Buckets { .. } => "counts, bounds",
        _ => "value",
    };

    let Some(grouping) = grouping else {
        return format!(
            "SELECT t, labels, {columns}, throwIf(uniqExact(series) OVER () > {MAX_SERIES_PER_LEAF}, '{SERIES_LIMIT_ERROR}') AS series_limit
FROM (
	{rows}
)
ORDER BY series, t"
        );
    };
    let limit = format!(
        "throwIf(uniqExact(labels) OVER () > {MAX_SERIES_PER_LEAF}, '{SERIES_LIMIT_ERROR}') AS series_limit"
    );
    match reading {
        // Series whose bounds differ cannot be summed; the bounds most series
        // in the group share win. Counts and bounds come from one `argMax` so
        // a tie cannot pair one layout's counts with another's bounds.
        Reading::Buckets { .. } => format!(
            "SELECT t, labels, tupleElement(picked, 1) AS counts, tupleElement(picked, 2) AS bounds, {limit}
FROM (
	SELECT t, labels, argMax((counts, bounds), (members, bounds)) AS picked
	FROM (
		SELECT t, labels, bounds, sumForEach(counts) AS counts, count() AS members
		FROM (
			{rows}
		)
		GROUP BY t, labels, bounds
	)
	GROUP BY t, labels
)
ORDER BY labels, t",
            rows = indent(&rows, 2),
        ),
        _ => {
            let value = match grouping.function {
                AggregateFunction::Sum => "sum(value)",
                AggregateFunction::Min => "min(value)",
                AggregateFunction::Max => "max(value)",
                AggregateFunction::Avg => "avg(value)",
                AggregateFunction::Count => "toFloat64(count())",
                AggregateFunction::Group => "toFloat64(1)",
            };
            format!(
                "SELECT t, labels, {value} AS value, {limit}
FROM (
	{rows}
)
GROUP BY t, labels
ORDER BY labels, t"
            )
        }
    }
}

/// One row per series and step from `{from}` through `{to}`: `(t, series, labels,
/// value)`, or `(t, series, labels, counts, bounds)` for buckets. `labels` is
/// an expression over `all_labels`, the series' full label map, built once
/// per row rather than per sample.
fn series_rows(
    source: &str,
    series: &str,
    column: &Column,
    reading: Reading,
    labels: &str,
    fixed_range: Option<Duration>,
) -> String {
    let mut having = "";
    let (inner, outer) = match reading {
        Reading::Growth { per_second } => {
            return growth_rows(source, series, column, per_second, labels, fixed_range);
        }
        Reading::Buckets { per_second } => {
            return bucket_rows(source, series, labels, fixed_range, per_second);
        }
        // A step whose latest row is a staleness marker has no sample, as
        // Prometheus drops a series at its marker.
        Reading::Last => {
            having = "\nHAVING stale = 0";
            (
                "Value, Flags".to_owned(),
                "argMax(Value, TimeUnix) AS value, argMax(bitAnd(Flags, 1), TimeUnix) AS stale",
            )
        }
        Reading::Max => ("Value".to_owned(), "max(Value) AS value"),
        Reading::Min => ("Value".to_owned(), "min(Value) AS value"),
        Reading::Avg => ("Value".to_owned(), "avg(Value) AS value"),
        Reading::Changes => (
            format!("Value, lagInFrame(Value, 1, Value) {PREVIOUS} AS before"),
            "toFloat64(countIf(Value != before)) AS value",
        ),
        Reading::Deriv => (
            "Value".to_owned(),
            "tupleElement(simpleLinearRegression(toFloat64(toUnixTimestamp64Nano(toDateTime64(TimeUnix, 9))) / 1e9, Value), 1) AS value",
        ),
    };
    format!(
        "SELECT t, series, {STEP_LABELS} AS all_labels, {labels} AS labels, {outer}
FROM (
	SELECT {BUCKET} AS t, {series} AS series, ResourceAttributes, Attributes, TimeUnix, {inner}
	FROM {source}
)
WHERE t >= {{from:UInt32}} AND t <= {{to:UInt32}}
GROUP BY t, series{having}"
    )
}

/// A sample contributes to the chart step that contains it, or to every
/// evaluation window that contains it when the query specifies a range.
fn counter_step(fixed_range: Option<Duration>) -> String {
    let Some(window) = fixed_range else {
        return BUCKET.to_owned();
    };
    let nanos = window.as_nanos();
    format!(
        "toUInt32(arrayJoin(range(toUInt64(greatest({BUCKET}, {{from:UInt32}})), least(toUInt64({{to:UInt32}}) + 1, toUInt64(intDiv({SAMPLE_NANOS} + {nanos} + 999999999, 1000000000))), toUInt64({{step:UInt32}}))))"
    )
}

/// Both samples in an increment must be in the fixed window `(t - window, t]`.
/// Dynamic chart buckets use the sample immediately before the boundary.
fn counter_window_filter(fixed_range: Option<Duration>) -> String {
    let mut filter = String::from("WHERE t >= {from:UInt32} AND t <= {to:UInt32}");
    if let Some(window) = fixed_range {
        let nanos = window.as_nanos();
        filter.push_str(&format!(
            "\n\tAND {PREVIOUS_NANOS} > toInt64(t) * 1000000000 - {nanos}
\tAND before_at < TimeUnix"
        ));
    }
    filter
}

fn observed_seconds() -> String {
    format!("sum({SAMPLE_NANOS} - {PREVIOUS_NANOS}) / 1000000000")
}

/// The chart-step approximation starts over after a stale gap. A fixed
/// range already limits the samples it includes to its own window.
fn counter_delta(fixed_range: Option<Duration>, delta: &str, zero: &str) -> String {
    if fixed_range.is_some() {
        delta.to_owned()
    } else {
        format!("if(dateDiff('second', before_at, TimeUnix) > {LOOKBACK_SECONDS}, {zero}, {delta})")
    }
}

/// Add each sample's reset-aware increment within its evaluation window.
/// A reset contributes the new value.
fn growth_rows(
    source: &str,
    series: &str,
    column: &Column,
    per_second: bool,
    labels: &str,
    fixed_range: Option<Duration>,
) -> String {
    let step_labels = column.step_labels();
    let column = format!("toFloat64({})", column.expr());
    let per_second = match (per_second, fixed_range) {
        (true, Some(_)) => format!(" / ({})", observed_seconds()),
        (true, None) => " / {step:UInt32}".to_owned(),
        (false, _) => String::new(),
    };
    let step = counter_step(fixed_range);
    let filter = counter_window_filter(fixed_range);
    let delta = counter_delta(
        fixed_range,
        "if(sample >= before, sample - before, sample)",
        "0",
    );
    format!(
        "SELECT {step} AS t, series, {step_labels} AS all_labels, {labels} AS labels, sum({delta}){per_second} AS value
FROM (
\tSELECT {series} AS series, ResourceAttributes, Attributes, TimeUnix, {column} AS sample, lagInFrame(sample, 1, sample) {PREVIOUS} AS before, lagInFrame(TimeUnix, 1, TimeUnix) {PREVIOUS} AS before_at
\tFROM {source}
)
{filter}
GROUP BY t, series",
        source = indent(source, 1),
    )
}

/// Count each increment separately, restarting a series when its bounds change.
fn bucket_rows(
    source: &str,
    series: &str,
    labels: &str,
    fixed_range: Option<Duration>,
    per_second: bool,
) -> String {
    let step = counter_step(fixed_range);
    let filter = counter_window_filter(fixed_range);
    // Chart-step rates have a common divisor, which cancels out at the
    // quantile. Fixed ranges can have different observed spans per series.
    let normalize = per_second && fixed_range.is_some();
    let duration = if normalize {
        format!(", {} AS sample_seconds", observed_seconds())
    } else {
        String::new()
    };
    let delta = counter_delta(
        fixed_range,
        "if(arrayAll((now, was) -> now >= was, BucketCounts, before), arrayMap((now, was) -> toUInt64(now - was), BucketCounts, before), BucketCounts)",
        "arrayMap(now -> toUInt64(0), BucketCounts)",
    );
    let rows = format!(
        "SELECT {step} AS t, series, {STEP_LABELS} AS all_labels, {labels} AS labels, sumForEach({delta}) AS counts, bounds{duration}
FROM (
\tSELECT {series} AS series, ResourceAttributes, Attributes, TimeUnix, ExplicitBounds AS bounds, BucketCounts, lagInFrame(BucketCounts, 1, BucketCounts) {PREVIOUS_WITH_BOUNDS} AS before, lagInFrame(TimeUnix, 1, TimeUnix) {PREVIOUS_WITH_BOUNDS} AS before_at
\tFROM {source}
)
{filter}
GROUP BY t, series, bounds",
        source = indent(source, 1),
    );
    if normalize {
        format!(
            "SELECT t, series, labels, arrayMap(n -> n / sample_seconds, counts) AS counts, bounds
FROM (
\t{}
)",
            indent(&rows, 1)
        )
    } else {
        rows
    }
}

fn indent(sql: &str, tabs: usize) -> String {
    sql.replace('\n', &format!("\n{}", "\t".repeat(tabs)))
}

/// A series' labels reduced to the grouping labels, matching how the plan
/// evaluator picks them: absent and empty values are left out. `__name__` is
/// `metric` when given; series past a function have no name.
fn group_labels(by: &[String], metric: Option<&str>) -> String {
    let pairs = by
        .iter()
        .map(|name| match (name.as_str(), metric) {
            ("__name__", Some(metric)) => format!("{}, {}", quote(name), quote(metric)),
            _ => format!("{}, all_labels[{}]", quote(name), quote(name)),
        })
        .collect::<Vec<_>>()
        .join(", ");
    format!("mapFilter((k, v) -> v != '', CAST(map({pairs}), 'Map(String, String)'))")
}

/// OTel `NoRecordedValue` rows: staleness markers stored as zero samples.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Markers {
    Skip,
    Keep,
}

/// The only builder of a leaf's `WHERE`. The cluster predicate comes first
/// and cannot be left out; it is also the sort key's first column, so it
/// bounds the scan to the cluster's range.
fn scope(
    names: &[String],
    column: &Column,
    matchers: &[Matcher],
    markers: Markers,
    fixed_range: Option<Duration>,
) -> String {
    let from = match fixed_range {
        Some(window) => {
            let seconds = window.as_nanos().div_ceil(1_000_000_000);
            format!("greatest(toInt64({{from:UInt32}}) - {seconds}, 0)")
        }
        None => "{query_from:UInt32}".to_owned(),
    };
    let mut terms = vec![
        "ProjectId = {project:String}".to_owned(),
        format!("TimeUnix >= toDateTime({from})"),
        "TimeUnix <= toDateTime({to:UInt32})".to_owned(),
    ];
    match markers {
        Markers::Skip => terms.push("bitAnd(Flags, 1) = 0".to_owned()),
        Markers::Keep => {}
    }
    terms.push(name_term(names));
    terms.extend(column.term());
    terms.extend(matchers.iter().map(matcher_term));
    terms.join("\n\t\tAND ")
}

fn name_term(names: &[String]) -> String {
    match names {
        [name] => format!("MetricName = {}", quote(name)),
        names => format!(
            "MetricName IN ({})",
            names
                .iter()
                .map(|n| quote(n))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

fn label(name: &str) -> String {
    match name {
        "job" => "ResourceAttributes['service.name']".to_owned(),
        "instance" => "ResourceAttributes['service.instance.id']".to_owned(),
        name => format!("Attributes[{}]", quote(name)),
    }
}

fn matcher_term(matcher: &Matcher) -> String {
    let label = label(&matcher.name);
    match &matcher.op {
        MatchOp::Equal => format!("{label} = {}", quote(&matcher.value)),
        MatchOp::NotEqual => format!("{label} != {}", quote(&matcher.value)),
        // Prometheus regexes are fully anchored RE2, as are ClickHouse's.
        MatchOp::Re(_) => format!("match({label}, {})", quote(&anchored(&matcher.value))),
        MatchOp::NotRe(_) => format!("NOT match({label}, {})", quote(&anchored(&matcher.value))),
    }
}

fn anchored(regex: &str) -> String {
    format!("^(?:{regex})$")
}

/// A ClickHouse string literal.
pub fn quote(value: &str) -> String {
    format!("'{}'", value.replace('\\', "\\\\").replace('\'', "\\'"))
}
