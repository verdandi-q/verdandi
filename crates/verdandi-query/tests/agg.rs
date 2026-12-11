use verdandi_core::filter::{Expr, Filter};
use verdandi_query::agg::{
    Agg, AggError, Cell, ColumnKind, Field, FieldMap, Param, Sketch, SketchWire, Slot, Sum, Window,
    layout, parse_aggs, parse_group, select, values,
};

fn window<'a>(filter: Option<&'a Expr>) -> Window<'a> {
    Window {
        file: "pq-1.parquet",
        streams: &["str-1"],
        segment: "seg-1",
        since_ms: 10,
        until_ms: 20,
        as_of: "id-9",
        filter,
    }
}

fn map() -> FieldMap {
    let mut map = FieldMap::new();
    map.insert("value.amount", "v_0", ColumnKind::Int);
    map.insert("value.name", "v_1", ColumnKind::Utf8);
    map.insert("value.ok", "v_2", ColumnKind::Bool);
    map.insert("header.x-locale", "v_3", ColumnKind::Utf8);
    map
}

#[test]
fn every_term_parses_to_its_canonical_key() {
    let table = [
        ("count", "count"),
        ("count(*)", "count"),
        ("count(value.n)", "count(value.n)"),
        ("sum(value.amount)", "sum(value.amount)"),
        ("min(header.X-Locale)", "min(header.x-locale)"),
        ("min(HEADER.X-Locale)", "min(header.x-locale)"),
        ("max(value.b)", "max(value.b)"),
        ("avg(value.c)", "avg(value.c)"),
        (
            "percentile(value.latency, 99)",
            "percentile(value.latency, 99)",
        ),
        (
            "percentile(value.latency, 99.5)",
            "percentile(value.latency, 99.5)",
        ),
    ];
    for (text, key) in table {
        let aggs = parse_aggs(text).unwrap();
        assert_eq!(aggs.len(), 1, "{text}");
        assert_eq!(aggs[0].key(), key, "{text}");
    }

    let aggs = parse_aggs(
        "  count  , count(value.n), sum( value.amount ), min(header.X-Locale), max(value.b), \
         avg(value.c), percentile(value.latency, 99)  ",
    )
    .unwrap();
    let keys: Vec<String> = aggs.iter().map(Agg::key).collect();
    assert_eq!(
        keys,
        vec![
            "count",
            "count(value.n)",
            "sum(value.amount)",
            "min(header.x-locale)",
            "max(value.b)",
            "avg(value.c)",
            "percentile(value.latency, 99)",
        ]
    );
}

#[test]
fn fields_are_canonical_and_bounded() {
    let field = Field::parse("  value.a.b  ").unwrap();
    assert_eq!(field.key(), "value.a.b");
    assert_eq!(
        field
            .segments()
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        vec!["value", "a", "b"]
    );

    let group = parse_group(" header.X-Locale ").unwrap();
    assert_eq!(group.key(), "header.x-locale");
    assert_eq!(
        group
            .segments()
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>(),
        vec!["header", "x-locale"]
    );

    let deep = format!("value.{}", vec!["a"; 16].join("."));
    assert!(matches!(Field::parse(&deep), Err(AggError::BadField(_))));

    let long = format!("value.{}", "a".repeat(1999));
    assert!(long.len() > 2000);
    assert!(matches!(Field::parse(&long), Err(AggError::BadField(_))));

    assert!(matches!(
        Field::parse("value.a..b"),
        Err(AggError::BadField(_))
    ));
    assert!(matches!(
        Field::parse("value.a b"),
        Err(AggError::BadField(_))
    ));
    assert!(matches!(
        Field::parse("value.a\"b"),
        Err(AggError::BadField(_))
    ));
    assert!(matches!(Field::parse(""), Err(AggError::BadField(_))));
    assert!(matches!(parse_group(""), Err(AggError::Empty)));

    for text in ["id", "stream", "attempt", "size", "name"] {
        assert!(
            matches!(Field::parse(text), Err(AggError::ForbiddenField(_))),
            "{text}"
        );
    }
}

#[test]
fn the_limits_and_bad_terms_are_rejected() {
    assert_eq!(parse_aggs("   "), Err(AggError::Empty));

    let many = (0..17)
        .map(|index| format!("count(value.f{index})"))
        .collect::<Vec<_>>()
        .join(",");
    assert_eq!(parse_aggs(&many), Err(AggError::TooMany));

    let percentiles = (0..9)
        .map(|index| format!("percentile(value.f{index}, 50)"))
        .collect::<Vec<_>>()
        .join(",");
    assert_eq!(parse_aggs(&percentiles), Err(AggError::TooManyPercentiles));

    assert_eq!(
        parse_aggs("count,count"),
        Err(AggError::Duplicate("count".to_owned()))
    );
    assert_eq!(
        parse_aggs("count(*), count"),
        Err(AggError::Duplicate("count".to_owned()))
    );

    for text in [
        "percentile(value.x,0)",
        "percentile(value.x,101)",
        "percentile(value.x,NaN)",
        "percentile(value.x,inf)",
        "percentile(value.x,)",
    ] {
        assert!(
            matches!(parse_aggs(text), Err(AggError::BadPercentile(_))),
            "{text}"
        );
    }

    for text in ["value.x", "stream", "value.a..b"] {
        assert!(
            matches!(parse_aggs(text), Err(AggError::UnknownTerm(_))),
            "{text}"
        );
    }
    assert!(matches!(
        parse_aggs("SUM(value.x)"),
        Err(AggError::UnknownTerm(_))
    ));
    assert!(matches!(
        parse_aggs("sum(stream)"),
        Err(AggError::ForbiddenField(_))
    ));
    assert!(matches!(
        parse_aggs("sum(value.a..b)"),
        Err(AggError::BadField(_))
    ));
    assert!(matches!(
        parse_aggs("sum(value.x; DROP TABLE pq)"),
        Err(AggError::BadField(_))
    ));
}

#[test]
fn a_typed_map_binds_the_envelope_and_the_filter_literals() {
    let filter = Filter::parse("value.amount > 5 and value.x_drop = 1").unwrap();
    let expr = filter.expr();
    let aggs = parse_aggs("count, sum(value.amount)").unwrap();
    let (plan, _) = select(&aggs, None, &window(Some(&expr)), &map()).unwrap();

    assert!(plan.sql.starts_with("SELECT count(*), sum(v_0)"));
    assert!(plan.sql.contains("FROM read_parquet('pq-1.parquet')"));
    assert!(plan.sql.contains(
        "WHERE stream IN (?) AND segment = ? AND \"at\" >= ? AND \"at\" <= ? AND id <= ?"
    ));
    assert!(plan.sql.contains("v_0 > ?"));
    assert!(!plan.sql.contains("x_drop"));
    assert_eq!(
        plan.params[..5].to_vec(),
        vec![
            Param::Text("str-1".to_owned()),
            Param::Text("seg-1".to_owned()),
            Param::Int(10),
            Param::Int(20),
            Param::Text("id-9".to_owned()),
        ]
    );
    assert_eq!(
        plan.params[5..].to_vec(),
        vec![
            Param::Int(5),
            Param::Text("$.x_drop".to_owned()),
            Param::Int(1),
        ]
    );
}

#[test]
fn a_select_binds_the_stream_first() {
    let aggs = parse_aggs("count").unwrap();
    let (plan, _) = select(&aggs, None, &window(None), &map()).unwrap();

    assert!(plan.sql.contains("WHERE stream IN (?) AND segment = ?"));
    assert_eq!(plan.params[0], Param::Text("str-1".to_owned()));
    assert_eq!(plan.params[1], Param::Text("seg-1".to_owned()));
}

#[test]
fn an_untyped_path_uses_a_bound_json_path() {
    let aggs =
        parse_aggs("sum(value.amount), count(value.amount), min(value.name), max(value.name)")
            .unwrap();
    let (plan, _) = select(&aggs, None, &window(None), &FieldMap::default()).unwrap();

    assert!(
        plan.sql
            .contains("sum(try_cast(json_extract_string(value::VARCHAR, ?) AS DOUBLE))")
    );
    assert!(
        plan.sql
            .contains("count(json_extract_string(value::VARCHAR, ?))")
    );
    assert!(
        plan.sql
            .contains("min(json_extract_string(value::VARCHAR, ?))")
    );
    assert!(
        plan.sql
            .contains("max(json_extract_string(value::VARCHAR, ?))")
    );
    assert!(!plan.sql.contains("$.amount"));
    assert!(!plan.sql.contains("$.name"));
    assert_eq!(
        plan.params
            .iter()
            .filter(|param| **param == Param::Text("$.amount".to_owned()))
            .count(),
        2
    );
    assert!(plan.params.contains(&Param::Text("$.name".to_owned())));
}

#[test]
fn a_header_path_uses_the_headers_object() {
    let aggs = parse_aggs("count(header.X-Locale)").unwrap();
    let (plan, _) = select(&aggs, None, &window(None), &FieldMap::default()).unwrap();
    assert!(plan.sql.contains("count(json_extract_string(headers, ?))"));
    assert_eq!(plan.params[0], Param::Text("$.x-locale".to_owned()));
}

#[test]
fn a_numeric_aggregate_on_an_untyped_header_casts() {
    let aggs = parse_aggs("sum(header.amount)").unwrap();
    let (plan, _) = select(&aggs, None, &window(None), &FieldMap::default()).unwrap();
    assert!(
        plan.sql
            .contains("sum(try_cast(json_extract_string(headers, ?) AS DOUBLE))"),
        "{}",
        plan.sql
    );
    assert_eq!(plan.params[0], Param::Text("$.amount".to_owned()));
}

#[test]
fn a_type_mismatch_emits_false() {
    for text in [
        "value.name = 1",
        "value.name = true",
        "value.amount = 'x'",
        "value.amount = true",
        "value.ok = 1",
        "value.ok = 'x'",
        "value.name ~ 1",
        "value.amount ~ 'x'",
    ] {
        let filter = Filter::parse(text).unwrap();
        let expr = filter.expr();
        let aggs = parse_aggs("count").unwrap();
        let (plan, _) = select(&aggs, None, &window(Some(&expr)), &map()).unwrap();
        assert!(plan.sql.contains("FALSE"), "{text}");
        assert_eq!(plan.params.len(), 5, "{text}");
    }
}

#[test]
fn min_and_max_use_a_typed_text_column() {
    let aggs = parse_aggs("min(value.name), max(value.name)").unwrap();
    let (plan, _) = select(&aggs, None, &window(None), &map()).unwrap();
    assert!(plan.sql.contains("min(v_1)"));
    assert!(plan.sql.contains("max(v_1)"));
}

#[test]
fn a_numeric_aggregate_on_a_text_column_becomes_null() {
    let aggs = parse_aggs("sum(value.name)").unwrap();
    let (plan, _) = select(&aggs, None, &window(None), &map()).unwrap();
    assert!(plan.sql.contains("sum(try_cast(v_1 AS DOUBLE))"));
    assert!(!plan.sql.contains("sum(v_1)"));

    let aggs = parse_aggs("sum(value.ok)").unwrap();
    let (plan, _) = select(&aggs, None, &window(None), &map()).unwrap();
    assert!(plan.sql.contains("sum(try_cast(v_2 AS DOUBLE))"));
}

#[test]
fn where_keeps_boolean_shape_and_escapes_like() {
    let filter =
        Filter::parse("value.amount > 5 and not (value.name ~ 'x_y%' or value.ok = true)").unwrap();
    let expr = filter.expr();
    let aggs = parse_aggs("count").unwrap();
    let (plan, _) = select(&aggs, None, &window(Some(&expr)), &map()).unwrap();

    assert!(plan.sql.contains(" AND "));
    assert!(plan.sql.contains(" OR "));
    assert!(plan.sql.contains("NOT ("));
    assert!(plan.sql.contains("v_1 LIKE '%' || ? || '%' ESCAPE '\\'"));
    assert!(plan.params.contains(&Param::Text("x\\_y\\%".to_owned())));
    assert!(plan.params.contains(&Param::Bool(true)));
}

#[test]
fn a_group_adds_the_alias_and_the_group_by() {
    let group = parse_group("value.name").unwrap();
    let aggs = parse_aggs("count, sum(value.amount)").unwrap();
    let (plan, _) = select(&aggs, Some(&group), &window(None), &map()).unwrap();
    assert!(plan.sql.starts_with("SELECT v_1 AS g, count(*), sum(v_0)"));
    assert!(plan.sql.ends_with("GROUP BY g, stream"));

    let (plain, _) = select(&aggs, None, &window(None), &map()).unwrap();
    assert!(plain.sql.ends_with("GROUP BY stream"));
}

#[test]
fn two_streams_share_one_plan_and_keep_the_group_by() {
    let streams = ["str-1", "str-2"];
    let win = Window {
        streams: &streams,
        ..window(None)
    };
    let group = parse_group("value.name").unwrap();
    let aggs = parse_aggs("count, sum(value.amount)").unwrap();
    let (plan, stream_column) = select(&aggs, Some(&group), &win, &map()).unwrap();

    assert!(
        plan.sql
            .starts_with("SELECT v_1 AS g, count(*), sum(v_0), stream")
    );
    assert!(plan.sql.contains(
        "WHERE stream IN (?, ?) AND segment = ? AND \"at\" >= ? AND \"at\" <= ? AND id <= ?"
    ));
    assert!(plan.sql.ends_with("GROUP BY g, stream"));
    assert_eq!(stream_column, 3);
    assert_eq!(
        plan.params[..3].to_vec(),
        vec![
            Param::Text("str-1".to_owned()),
            Param::Text("str-2".to_owned()),
            Param::Text("seg-1".to_owned()),
        ]
    );
    assert_eq!(
        plan.params[3..].to_vec(),
        vec![
            Param::Int(10),
            Param::Int(20),
            Param::Text("id-9".to_owned()),
        ]
    );

    let percentiles = parse_aggs("percentile(value.amount, 50)").unwrap();
    let (query, value_column) = values(&percentiles, Some(&group), &win, &map())
        .unwrap()
        .expect("a values query");
    assert!(query.plan.sql.starts_with("SELECT v_1 AS g, v_0, stream"));
    assert!(
        query
            .plan
            .sql
            .contains("WHERE stream IN (?, ?) AND segment = ?")
    );
    assert!(
        query
            .plan
            .sql
            .ends_with(" QUALIFY row_number() OVER (PARTITION BY stream) <= 1000000")
    );
    assert_eq!(value_column, 2);
    assert_eq!(
        query.plan.params[..3].to_vec(),
        vec![
            Param::Text("str-1".to_owned()),
            Param::Text("str-2".to_owned()),
            Param::Text("seg-1".to_owned()),
        ]
    );
}

#[test]
fn a_percentile_query_caps_rows_per_stream() {
    let streams = ["str-1", "str-2"];
    let win = Window {
        streams: &streams,
        ..window(None)
    };
    let aggs = parse_aggs("percentile(value.amount, 50)").unwrap();
    let (query, _) = values(&aggs, None, &win, &map())
        .unwrap()
        .expect("a values query");

    assert!(
        query
            .plan
            .sql
            .contains("QUALIFY row_number() OVER (PARTITION BY stream) <= 1000000")
    );
    assert!(!query.plan.sql.contains("LIMIT 1000000"));
}

#[test]
fn an_empty_stream_list_is_refused_before_sql() {
    let streams: [&str; 0] = [];
    let win = Window {
        streams: &streams,
        ..window(None)
    };
    let aggs = parse_aggs("count").unwrap();
    assert!(matches!(
        select(&aggs, None, &win, &map()),
        Err(AggError::NoStreams)
    ));

    let aggs = parse_aggs("percentile(value.amount, 50)").unwrap();
    assert!(matches!(
        values(&aggs, None, &win, &map()),
        Err(AggError::NoStreams)
    ));
}

#[test]
fn an_untyped_group_uses_a_bound_json_path() {
    let group = parse_group("header.X").unwrap();
    let aggs = parse_aggs("count").unwrap();
    let (plan, _) = select(&aggs, Some(&group), &window(None), &FieldMap::default()).unwrap();
    assert!(plan.sql.contains("json_extract_string(headers, ?) AS g"));
    assert_eq!(plan.params[0], Param::Text("$.x".to_owned()));
}

#[test]
fn a_map_column_must_be_a_typed_column_name() {
    let aggs = parse_aggs("sum(value.amount)").unwrap();
    for column in ["v_0; DROP TABLE pq", "amount", "v_", "v_x", ""] {
        let mut map = FieldMap::new();
        map.insert("value.amount", column, ColumnKind::Int);
        assert!(
            matches!(
                select(&aggs, None, &window(None), &map),
                Err(AggError::BadField(_))
            ),
            "{column}"
        );
    }
}

#[test]
fn the_file_path_is_quoted() {
    let win = Window {
        file: "a'b.parquet",
        ..window(None)
    };
    let (plan, _) = select(
        &parse_aggs("count").unwrap(),
        None,
        &win,
        &FieldMap::default(),
    )
    .unwrap();
    assert!(plan.sql.contains("read_parquet('a''b.parquet')"));
}

#[test]
fn percentile_binds_a_fraction() {
    let aggs = parse_aggs("percentile(value.amount, 99)").unwrap();
    let (plan, _) = select(&aggs, None, &window(None), &map()).unwrap();
    assert_eq!(plan.params[0], Param::Float(0.99));
    assert!(plan.sql.contains("quantile_cont(v_0, ?)"));

    let (untyped, _) = select(&aggs, None, &window(None), &FieldMap::default()).unwrap();
    assert_eq!(untyped.params[0], Param::Text("$.amount".to_owned()));
    assert_eq!(untyped.params[1], Param::Float(0.99));
}

#[test]
fn values_selects_one_column_per_distinct_field() {
    let aggs = parse_aggs(
        "percentile(value.amount, 50), percentile(value.amount, 90), percentile(value.name, 50)",
    )
    .unwrap();
    let group = parse_group("value.ok").unwrap();
    let (query, _) = values(&aggs, Some(&group), &window(None), &map())
        .unwrap()
        .expect("a values query");

    assert_eq!(
        query.fields,
        vec!["value.amount".to_owned(), "value.name".to_owned()]
    );
    assert!(
        query
            .plan
            .sql
            .starts_with("SELECT v_2 AS g, v_0, try_cast(v_1 AS DOUBLE)")
    );
    assert!(
        query
            .plan
            .sql
            .ends_with(" QUALIFY row_number() OVER (PARTITION BY stream) <= 1000000")
    );
    assert_eq!(query.plan.sql.matches("v_0").count(), 1);

    let plain = values(
        &parse_aggs("count, sum(value.amount)").unwrap(),
        None,
        &window(None),
        &map(),
    )
    .unwrap();
    assert!(plain.is_none());
}

#[test]
fn a_sketch_quantile_is_close() {
    let mut sketch = Sketch::new();
    for value in 1..=100 {
        sketch.add(f64::from(value));
    }
    let median = sketch.quantile(50.0).expect("a median");
    assert!((median - 50.0).abs() <= 5.0, "{median}");
}

#[test]
fn a_merged_sketch_matches_the_whole() {
    let mut left = Sketch::new();
    let mut right = Sketch::new();
    for value in 1..=50 {
        left.add(f64::from(value));
    }
    for value in 51..=100 {
        right.add(f64::from(value));
    }
    left.merge(&right);
    let median = left.quantile(50.0).expect("a median");
    assert!((median - 50.0).abs() <= 5.0, "{median}");
}

#[test]
fn an_empty_sketch_round_trips_to_an_empty_sketch() {
    let back = Sketch::from_wire(&Sketch::new().to_wire());
    assert!(back.quantile(50.0).is_none());
}

#[test]
fn a_sketch_survives_the_wire() {
    let mut sketch = Sketch::new();
    for value in 1..=10_000 {
        sketch.add(f64::from(value));
    }
    let back = Sketch::from_wire(&sketch.to_wire());
    assert_eq!(sketch.quantile(0.0), Some(1.0));
    assert_eq!(sketch.quantile(100.0), Some(10_000.0));
    assert_eq!(back.quantile(0.0), Some(1.0));
    assert_eq!(back.quantile(100.0), Some(10_000.0));
    for p in [50.0, 90.0, 99.0] {
        let before = sketch.quantile(p).unwrap();
        let after = back.quantile(p).unwrap();
        let error = (after - before).abs() / before.abs();
        assert!(error <= 0.01, "p={p} before={before} after={after}");
    }
}

#[test]
fn wire_sketches_merge_like_the_originals() {
    let mut a = Sketch::new();
    let mut b = Sketch::new();
    for value in 1..=5_000 {
        a.add(f64::from(value));
    }
    for value in 5_001..=10_000 {
        b.add(f64::from(value));
    }
    let mut direct = a.clone();
    direct.merge(&b);
    let mut via_wire = Sketch::from_wire(&a.to_wire());
    via_wire.merge(&Sketch::from_wire(&b.to_wire()));
    for p in [50.0, 90.0, 99.0] {
        let expected = direct.quantile(p).unwrap();
        let actual = via_wire.quantile(p).unwrap();
        let error = (actual - expected).abs() / expected.abs();
        assert!(error <= 0.01, "p={p} expected={expected} actual={actual}");
    }
}

#[test]
fn the_wire_round_trips_through_json_with_short_keys() {
    let mut sketch = Sketch::new();
    for value in 1..=100 {
        sketch.add(f64::from(value));
    }
    let wire = sketch.to_wire();
    let text = serde_json::to_string(&wire).unwrap();
    let back: SketchWire = serde_json::from_str(&text).unwrap();
    assert_eq!(back, wire);

    let value: serde_json::Value = serde_json::from_str(&text).unwrap();
    let mut keys: Vec<&str> = value
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    assert_eq!(keys, vec!["c", "hi", "lo", "n", "w"]);
}

#[test]
fn a_wire_sketch_keeps_the_true_extrema() {
    let mut sketch = Sketch::new();
    for _ in 0..9_999 {
        sketch.add(0.0);
    }
    sketch.add(1_000_000.0);
    assert_eq!(sketch.quantile(100.0), Some(1_000_000.0));
    assert_eq!(sketch.quantile(0.0), Some(0.0));

    let wire = sketch.to_wire();
    let back = Sketch::from_wire(&wire);
    assert_eq!(back.quantile(100.0), Some(1_000_000.0));
    assert_eq!(back.quantile(0.0), Some(0.0));

    let value = serde_json::to_value(&wire).unwrap();
    assert_eq!(value["lo"], serde_json::json!(0.0));
    assert_eq!(value["hi"], serde_json::json!(1_000_000.0));
}

fn wire_from_json(count: u64, centroids: &[f64], weights: &[f64]) -> SketchWire {
    serde_json::from_value(serde_json::json!({
        "n": count,
        "c": centroids,
        "w": weights,
    }))
    .unwrap()
}

#[test]
fn a_wire_count_does_not_skew_the_quantiles() {
    let wire = wire_from_json(999, &[1.0, 2.0, 3.0], &[1.0, 1.0, 1.0]);
    let back = Sketch::from_wire(&wire);

    let mut three = Sketch::new();
    for value in 1..=3 {
        three.add(f64::from(value));
    }
    for p in [0.0, 25.0, 50.0, 75.0, 100.0] {
        assert_eq!(back.quantile(p), three.quantile(p), "p={p}");
    }
}

#[test]
fn a_wire_negative_weight_is_ignored() {
    let wire = wire_from_json(3, &[1.0, 2.0, 1000.0], &[1.0, 1.0, -1.0]);
    let back = Sketch::from_wire(&wire);
    assert_eq!(back.quantile(100.0), Some(2.0));
    assert_eq!(back.quantile(0.0), Some(1.0));
}

#[test]
fn a_wire_length_mismatch_is_an_empty_sketch() {
    let wire = SketchWire {
        count: 2,
        centroids: vec![1.0, 2.0],
        weights: vec![1.0],
        min: None,
        max: None,
    };
    assert!(Sketch::from_wire(&wire).quantile(50.0).is_none());
}

#[test]
fn where_rejects_the_envelope_fields() {
    for text in ["id = 'x'", "stream = 'x'", "attempt = 1", "size = 1"] {
        let filter = Filter::parse(text).unwrap();
        let expr = filter.expr();
        let aggs = parse_aggs("count").unwrap();
        let result = select(&aggs, None, &window(Some(&expr)), &map());
        assert!(matches!(result, Err(AggError::ForbiddenField(_))), "{text}");
    }
}

#[test]
fn typed_bool_compares_only_equality() {
    let filter = Filter::parse("value.ok = true").unwrap();
    let expr = filter.expr();
    let aggs = parse_aggs("count").unwrap();
    let (plan, _) = select(&aggs, None, &window(Some(&expr)), &map()).unwrap();
    assert!(plan.sql.contains("v_2 = ?"));
    assert!(plan.params.contains(&Param::Bool(true)));

    let filter = Filter::parse("value.ok < true").unwrap();
    let expr = filter.expr();
    let (plan, _) = select(&aggs, None, &window(Some(&expr)), &map()).unwrap();
    assert!(plan.sql.contains("FALSE"));
}

#[test]
fn null_uses_is_null() {
    let filter =
        Filter::parse("value.name = null and value.name != null and value.name < null").unwrap();
    let expr = filter.expr();
    let aggs = parse_aggs("count").unwrap();
    let (plan, _) = select(&aggs, None, &window(Some(&expr)), &map()).unwrap();
    assert!(plan.sql.contains("v_1 IS NULL"));
    assert!(plan.sql.contains("v_1 IS NOT NULL"));
    assert!(plan.sql.contains("FALSE"));
    assert_eq!(plan.params.len(), 5);
}

#[test]
fn sum_add_is_saturating_and_a_float_wins() {
    let mut sum = Sum::Int(i128::MAX);
    sum.add(Sum::Int(1));
    assert_eq!(sum, Sum::Int(i128::MAX));

    let mut sum = Sum::Int(i128::MIN);
    sum.add(Sum::Int(-1));
    assert_eq!(sum, Sum::Int(i128::MIN));

    let mut sum = Sum::Int(2);
    sum.add(Sum::Float(0.5));
    assert_eq!(sum, Sum::Float(2.5));

    let mut sum = Sum::Float(0.5);
    sum.add(Sum::Int(2));
    assert_eq!(sum, Sum::Float(2.5));

    let mut sum = Sum::Float(0.5);
    sum.add(Sum::Float(0.25));
    assert_eq!(sum, Sum::Float(0.75));
}

#[test]
fn cell_min_and_max_ignore_null_and_keep_the_first_on_mixed_kinds() {
    assert_eq!(Cell::Null.min(Cell::Int(2)), Cell::Int(2));
    assert_eq!(Cell::Int(2).min(Cell::Null), Cell::Int(2));
    assert_eq!(Cell::Null.max(Cell::Int(2)), Cell::Int(2));
    assert_eq!(Cell::Int(2).max(Cell::Null), Cell::Int(2));

    assert_eq!(Cell::Int(1).min(Cell::Int(2)), Cell::Int(1));
    assert_eq!(Cell::Int(1).max(Cell::Int(2)), Cell::Int(2));
    assert_eq!(
        Cell::Text("a".to_owned()).min(Cell::Text("b".to_owned())),
        Cell::Text("a".to_owned())
    );
    assert_eq!(
        Cell::Text("a".to_owned()).max(Cell::Text("b".to_owned())),
        Cell::Text("b".to_owned())
    );
    assert_eq!(Cell::Bool(true).max(Cell::Bool(false)), Cell::Bool(true));
    assert_eq!(Cell::Float(1.5).min(Cell::Float(2.5)), Cell::Float(1.5));

    assert_eq!(Cell::Int(1).min(Cell::Text("a".to_owned())), Cell::Int(1));
    assert_eq!(
        Cell::Int(1).max(Cell::Text("a".to_owned())),
        Cell::Text("a".to_owned())
    );
    assert_eq!(Cell::Text("a".to_owned()).min(Cell::Int(1)), Cell::Int(1));
    assert_eq!(
        Cell::Text("a".to_owned()).max(Cell::Int(1)),
        Cell::Text("a".to_owned())
    );
}

#[test]
fn cell_min_and_max_across_kinds_are_order_independent() {
    let min = Cell::Int(9).min(Cell::Text("10".to_owned()));
    let min_rev = Cell::Text("10".to_owned()).min(Cell::Int(9));
    assert_eq!(min, Cell::Int(9));
    assert_eq!(min_rev, Cell::Int(9));

    let max = Cell::Int(9).max(Cell::Text("10".to_owned()));
    let max_rev = Cell::Text("10".to_owned()).max(Cell::Int(9));
    assert_eq!(max, Cell::Text("10".to_owned()));
    assert_eq!(max_rev, Cell::Text("10".to_owned()));

    let min = Cell::Int(9).min(Cell::Float(10.5));
    let min_rev = Cell::Float(10.5).min(Cell::Int(9));
    assert_eq!(min, Cell::Int(9));
    assert_eq!(min_rev, Cell::Int(9));

    let max = Cell::Int(9).max(Cell::Float(10.5));
    let max_rev = Cell::Float(10.5).max(Cell::Int(9));
    assert_eq!(max, Cell::Float(10.5));
    assert_eq!(max_rev, Cell::Float(10.5));

    let min = Cell::Bool(true).min(Cell::Float(-2.5));
    let min_rev = Cell::Float(-2.5).min(Cell::Bool(true));
    assert_eq!(min, Cell::Bool(true));
    assert_eq!(min_rev, Cell::Bool(true));
}

#[test]
fn layout_lists_one_slot_per_column() {
    let aggs =
        parse_aggs("count, sum(value.a), avg(value.a), min(value.b), percentile(value.b, 50)")
            .unwrap();
    assert_eq!(
        layout(&aggs, true),
        vec![
            Slot::Group,
            Slot::Count,
            Slot::Sum,
            Slot::AvgSum,
            Slot::AvgCount,
            Slot::Min,
            Slot::Percentile,
        ]
    );
    assert_eq!(
        layout(&aggs, false),
        vec![
            Slot::Count,
            Slot::Sum,
            Slot::AvgSum,
            Slot::AvgCount,
            Slot::Min,
            Slot::Percentile,
        ]
    );
}

#[test]
fn an_average_selects_sum_and_count() {
    let mut map = FieldMap::new();
    map.insert("value.n", "v_0", ColumnKind::Int);
    let aggs = parse_aggs("avg(value.n)").unwrap();
    let (plan, _) = select(&aggs, None, &window(None), &map).unwrap();

    assert!(plan.sql.starts_with("SELECT sum(v_0), count(v_0)"));
    assert!(!plan.sql.contains("avg("));
    assert_eq!(
        plan.params,
        vec![
            Param::Text("str-1".to_owned()),
            Param::Text("seg-1".to_owned()),
            Param::Int(10),
            Param::Int(20),
            Param::Text("id-9".to_owned()),
        ]
    );
}

#[test]
fn an_average_on_a_text_column_casts_both() {
    let mut map = FieldMap::new();
    map.insert("value.name", "v_0", ColumnKind::Utf8);
    let aggs = parse_aggs("avg(value.name)").unwrap();
    let (plan, _) = select(&aggs, None, &window(None), &map).unwrap();

    assert!(
        plan.sql
            .starts_with("SELECT sum(try_cast(v_0 AS DOUBLE)), count(try_cast(v_0 AS DOUBLE))")
    );
}

#[test]
fn every_error_has_a_message_and_a_next_step() {
    let errors = [
        AggError::Empty,
        AggError::TooMany,
        AggError::TooManyPercentiles,
        AggError::Duplicate("count".to_owned()),
        AggError::UnknownTerm("x".to_owned()),
        AggError::BadField("x".to_owned()),
        AggError::BadPercentile("0".to_owned()),
        AggError::ForbiddenField("id".to_owned()),
        AggError::NoStreams,
    ];
    for error in errors {
        assert!(!error.message().is_empty());
        assert!(!error.next().is_empty());
    }
}
