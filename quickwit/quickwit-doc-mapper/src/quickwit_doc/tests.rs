// Copyright 2021-Present Datadog, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::BTreeMap;

use itertools::Itertools;
use quickwit_common::shared_consts::FIELD_PRESENCE_FIELD_NAME;
use serde_json::json;
use tantivy::schema::document::ReferenceValue;
use tantivy::schema::{Document, OwnedValue, Schema, Value};

use super::QuickwitValue::Leaf;
use super::*;
use crate::{
    DOCUMENT_SIZE_FIELD_NAME, DYNAMIC_FIELD_NAME, DocMapper, JsonObject, RoutingExpr,
    SOURCE_FIELD_NAME,
};

fn sort_object_keys(value: &mut OwnedValue) {
    match value {
        OwnedValue::Object(entries) => {
            entries.sort_unstable_by(|(left, _), (right, _)| left.cmp(right));
            entries
                .iter_mut()
                .for_each(|(_, child)| sort_object_keys(child));
        }
        OwnedValue::Array(items) => items.iter_mut().for_each(sort_object_keys),
        _ => (),
    }
}

fn named_fields(doc: &impl Document, schema: &Schema) -> BTreeMap<String, Vec<OwnedValue>> {
    let mut fields = doc.to_named_doc(schema).0;
    for values in fields.values_mut() {
        values.iter_mut().for_each(sort_object_keys);
    }
    if let Some(hashes) = fields.get_mut(FIELD_PRESENCE_FIELD_NAME) {
        hashes.sort_unstable_by_key(|value| match value {
            OwnedValue::U64(hash) => *hash,
            _ => panic!("invalid field presence hash: {value:?}"),
        });
    }
    fields
}

type MappedTestEntry = (usize, Result<(u64, QuickwitDoc), crate::DocParsingError>);

fn map_batch(
    batch: &mut QuickwitDocBatch,
    mapper: &DocMapper,
) -> std::vec::IntoIter<MappedTestEntry> {
    let results = batch.map_pending(mapper);
    let data = batch.take_data();
    results
        .into_iter()
        .map(|(len, result)| {
            (
                len,
                result.map(|(partition, doc)| (partition, doc.into_quickwit_doc(data.clone()))),
            )
        })
        .collect::<Vec<_>>()
        .into_iter()
}

fn root_obj(doc: &QuickwitDoc) -> QuickwitObject<'_> {
    decode_root_object(doc.data.nodes.get(doc.doc_slice))
}

fn map_one(mapper: &DocMapper, input: &str) -> Result<(u64, QuickwitDoc), crate::DocParsingError> {
    let mut batch = QuickwitDocBatch::default();
    batch.parse(input.as_bytes()).unwrap();
    map_batch(&mut batch, mapper).next().unwrap().1
}

#[test]
fn batch_parsing_interning_and_deserialization() -> anyhow::Result<()> {
    let (first, second) = (
        br#"{"tag":["tag",{"tag":"\u0074ag"}]}"#,
        br#"{"value":"tag"}"#,
    );
    let mut batch = QuickwitDocBatch::default();
    batch.parse(first)?;
    for bad in [
        "",
        "{",
        r#"{"secret":["rejected",]}"#,
        r#"{"a":0} false"#,
        "null",
        "[]",
    ] {
        assert!(batch.parse(bad.as_bytes()).is_err(), "{bad}");
    }
    assert!(batch.push_serialize(&json!(["not an object"]), 10).is_err());
    batch.parse(second)?;
    batch.push_serialize(&json!({"value": "tag"}), 300)?;
    batch.push_plain_text("tag");

    let lens: Vec<usize> = batch.docs.iter().map(|doc| doc.original_len).collect();
    assert_eq!(lens, [first.len(), second.len(), 300, 3]);
    let doc_obj = |idx: usize| decode_root_object(batch.data.nodes.get(batch.docs[idx].doc_slice));
    let dict = &batch.data.dictionary;
    assert!(dict.lookup_key_id("secret").is_none());
    let value_key_id = doc_obj(1).entries().next().unwrap().0;
    assert_eq!(doc_obj(2).entries().next().unwrap().0, value_key_id);
    for (idx, key) in [(1, "value"), (2, "value"), (3, "plain_text")] {
        assert_eq!(
            doc_obj(idx).get(key, dict).map(|v| match v {
                Leaf(QuickwitLeafValue::Str(s)) => s,
                other => panic!("expected string for doc {idx}.{key}, got {other:?}"),
            }),
            Some("tag")
        );
    }

    // Mapping errors keep the original length and leave sibling docs intact; reusing the batch
    // starts fresh storage; long values stay inline while long duplicate keys deduplicate.
    let mapper: DocMapper = serde_json::from_value(json!({"field_mappings":[
        {"name":"data","type":"array<bytes>","input_format":"hex"}
    ]}))?;
    let mut batch = QuickwitDocBatch::default();
    let invalid = br#"{"data":["ff","aa","invalid"]}"#;
    batch.parse(br#"{"data":"ff"}"#)?;
    batch.parse(invalid)?;
    batch.parse(br#"{"data":"cc"}"#)?;
    let mut mapped = map_batch(&mut batch, &mapper);
    let (_, first) = mapped.next().unwrap().1?;
    let (len, error) = mapped.next().unwrap();
    assert_eq!(len, invalid.len());
    assert!(matches!(error, Err(crate::DocParsingError::ValueError(path, _)) if path == "data"));
    let (_, last) = mapped.next().unwrap().1?;
    assert!(std::ptr::eq(&first.data.dictionary, &last.data.dictionary));
    let bytes_of = |doc: &QuickwitDoc| -> Vec<Vec<u8>> {
        doc.iter_fields_and_values()
            .filter_map(|(_, v)| v.as_bytes().map(<[u8]>::to_vec))
            .collect()
    };
    assert_eq!(bytes_of(&first), vec![vec![0xff]]);
    assert_eq!(bytes_of(&last), vec![vec![0xcc]]);

    let long_key = "k".repeat(300);
    let long_val = "v".repeat(300);
    batch.parse(format!(r#"{{"{long_key}":"first","{long_key}":"{long_val}"}}"#).as_bytes())?;
    let next_doc = map_batch(&mut batch, &mapper).next().unwrap().1?.1;
    assert!(!std::ptr::eq(
        &first.data.dictionary,
        &next_doc.data.dictionary
    ));
    let entries: Vec<_> = root_obj(&next_doc)
        .iter(&next_doc.data.dictionary)
        .collect();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].0, long_key);
    assert!(matches!(entries[0].1, Leaf(QuickwitLeafValue::Str(s)) if s == long_val));

    // Literal dotted keys vs nested objects, duplicate last-wins, negative zero, and wide objects.
    let empty_mapper: DocMapper = serde_json::from_str("{}")?;
    let (_, doc) = map_one(
        &empty_mapper,
        r#"{"first":1,"custom":{"k":false,"k":true},"values":[-1,2,1.5,-0.0,null],"custom.k":false,"first":null}"#,
    )?;
    let obj = root_obj(&doc);
    let dict = &doc.data.dictionary;
    assert_eq!(
        obj.iter(dict).map(|(k, _)| k).collect::<Vec<_>>(),
        ["first", "custom", "values", "custom.k"]
    );
    assert!(matches!(
        obj.get_path(&["custom".into(), "k".into()], dict),
        Some(Leaf(QuickwitLeafValue::Bool(true)))
    ));
    assert!(matches!(
        obj.get_path(&["custom.k".into()], dict),
        Some(Leaf(QuickwitLeafValue::Bool(false)))
    ));
    let Some(QuickwitValue::Array(items)) = obj.get("values", dict) else {
        panic!()
    };
    let leaves: Vec<_> = items
        .iter()
        .map(|item| match item {
            Leaf(leaf) => leaf,
            _ => panic!(),
        })
        .collect();
    assert_eq!(
        leaves[..3],
        [
            QuickwitLeafValue::I64(-1),
            QuickwitLeafValue::U64(2),
            QuickwitLeafValue::F64(1.5),
        ]
    );
    assert!(matches!(leaves[3], QuickwitLeafValue::F64(n) if n.is_sign_negative() && n == 0.0));

    let fields = (0..512).map(|i| format!(r#""k{i}":{i}"#)).join(",");
    let (_, wide) = map_one(
        &empty_mapper,
        &format!(r#"{{{fields},"k0":true,"k511":true}}"#),
    )?;
    assert_eq!(root_obj(&wide).len(), 512);
    for key in ["k0", "k511"] {
        assert!(matches!(
            root_obj(&wide).get(key, &wide.data.dictionary),
            Some(Leaf(QuickwitLeafValue::Bool(true)))
        ));
    }
    Ok(())
}

#[test]
fn routing_matches_json() {
    let source = r#"{
        "key.with.dot":{"a":[{"a":true,"b":1.0},[],{}],"b":27,"z":null,"b":-1},
        "nil":null,
        "nums":[0,-0,1,-1,-9223372036854775808,18446744073709551615,18446744073709551616,-0.0,5e-10],
        "tenant":{"name":"münchen","nested":["literal",false]}
    }"#;
    let json: JsonObject = serde_json::from_str(source).unwrap();
    let mapper: DocMapper = serde_json::from_str("{}").unwrap();
    let mut batch = QuickwitDocBatch::default();
    batch.parse(br#"{"prefix":"offset_ids"}"#).unwrap();
    batch.parse(source.as_bytes()).unwrap();
    let (_, doc) = map_batch(&mut batch, &mapper).last().unwrap().1.unwrap();
    let doc_ref = (root_obj(&doc), &doc.data.dictionary);
    for expr in [
        "",
        r"key\.with\.dot",
        "tenant.name",
        "tenant.nested.name",
        "absent",
        "nil",
        "nums",
        r"hash_mod((key\.with\.dot,tenant), 5),tenant.nested",
    ] {
        let routing = RoutingExpr::new(expr).unwrap();
        assert_eq!(
            routing.eval_hash(&doc_ref),
            routing.eval_hash(&json),
            "{expr}"
        );
    }
}

#[test]
fn scalar_types_coercion_and_errors() {
    let mapper: DocMapper = serde_json::from_value(json!({
        "mode": "strict",
        "field_mappings": [
            {"name": "i64", "type": "i64"},
            {"name": "i64_strict", "type": "i64", "coerce": false},
            {"name": "u64", "type": "u64"},
            {"name": "f64", "type": "f64"},
            {"name": "bool", "type": "bool"},
            {"name": "text", "type": "text"},
            {"name": "ip", "type": "ip"},
            {"name": "b64", "type": "bytes"},
            {"name": "hex", "type": "bytes", "input_format": "hex"},
            {"name": "ts", "type": "datetime"},
            {"name": "ts_fmt", "type": "datetime", "input_formats": ["%Y/%m/%d"]},
            {"name": "json", "type": "json"},
            {"name": "nested", "type": "object", "field_mappings": [{"name": "ips", "type": "array<ip>"}]}
        ]
    }))
    .unwrap();
    let schema = mapper.schema();
    let fields = |input: &str| named_fields(&map_one(&mapper, input).unwrap().1, &schema);

    assert_eq!(
        fields(
            r#"{"i64":"42","i64_strict":1,"u64":"18446744073709551615","f64":"-1.25e2","bool":true,"text":"hi"}"#
        ),
        BTreeMap::from([
            ("bool".into(), vec![OwnedValue::Bool(true)]),
            ("f64".into(), vec![OwnedValue::F64(-125.0)]),
            ("i64".into(), vec![OwnedValue::I64(42)]),
            ("i64_strict".into(), vec![OwnedValue::I64(1)]),
            ("text".into(), vec![OwnedValue::Str("hi".into())]),
            ("u64".into(), vec![OwnedValue::U64(u64::MAX)]),
        ])
    );
    let parsed_json = fields(
        r#"{"hex":"00fF","ts_fmt":"2025/01/30","json":{"a":[null,-1,0,18446744073709551615,"2020-08-01T06:30:10.123456789+04:30","2262-04-11T23:47:16.854775808Z"]}}"#,
    );
    assert_eq!(parsed_json["hex"], [OwnedValue::Bytes(vec![0x00, 0xff])]);
    assert!(matches!(parsed_json["ts_fmt"][0], OwnedValue::Date(_)));
    assert!(matches!(
        &parsed_json["json"][0],
        OwnedValue::Object(entries) if matches!(&entries[0].1, OwnedValue::Array(items) if items.len() == 6 && matches!(items[4], OwnedValue::Date(_)) && matches!(items[5], OwnedValue::Str(_)))
    ));
    assert!(fields(r#"{"i64":null,"nested":[null]}"#).is_empty());
    assert_eq!(
        fields(r#"{"nested":{"ips":["2001:db8::1",null,"127.0.0.1"]}}"#)["nested.ips"].len(),
        2
    );

    assert!(matches!(
        map_one(&mapper, r#"{"i64":[1]}"#),
        Err(crate::DocParsingError::MultiValuesNotSupported(p)) if p == "i64"
    ));
    for (invalid, expected_path) in [
        (r#"{"i64_strict":"42"}"#, "i64_strict"),
        (r#"{"i64_strict":1.0}"#, "i64_strict"),
        (r#"{"i64":18446744073709551615}"#, "i64"),
        (r#"{"u64":-1}"#, "u64"),
        (r#"{"bool":"true"}"#, "bool"),
        (r#"{"ip":"bad"}"#, "ip"),
        (r#"{"b64":"*"}"#, "b64"),
        (r#"{"hex":"xyz"}"#, "hex"),
        (r#"{"ts":true}"#, "ts"),
        (r#"{"json":"not-an-object"}"#, "json"),
        (r#"{"nested":false}"#, "nested"),
        (r#"{"nested":{"ips":["::1","bad"]}}"#, "nested.ips"),
    ] {
        assert!(
            matches!(
                map_one(&mapper, invalid),
                Err(crate::DocParsingError::ValueError(path, _)) if path == expected_path
            ),
            "{invalid}"
        );
    }
    for (invalid, expected_path) in [
        (r#"{"nested":{"unknown":1}}"#, "nested.unknown"),
        (r#"{"unknown":1}"#, "unknown"),
    ] {
        assert!(
            matches!(
                map_one(&mapper, invalid),
                Err(crate::DocParsingError::NoSuchFieldInSchema(path)) if path == expected_path
            ),
            "{invalid}"
        );
    }
}

#[test]
fn stored_source_dynamic_concatenate_and_batch_dedup() -> anyhow::Result<()> {
    let mapper: DocMapper = serde_json::from_value(json!({
        "mode":"dynamic", "store_source":true, "index_field_presence":true,
        "store_document_size":true, "partition_key":"user.id",
        "field_mappings":[
            {"name":"user", "type":"object", "field_mappings":[{"name":"id", "type":"u64"}]},
            {"name":"user.id", "type":"text"},
            {"name":"base64", "type":"array<bytes>", "input_format":"base64"},
            {"name":"hex", "type":"array<bytes>", "input_format":"hex"},
            {"name":"address", "type":"ip"},
            {"name":"entries", "type":"array<json>"},
            {"name":"sequence", "type":"tie_breaker"},
            {"name":"mapped", "type":"concatenate", "concatenate_fields":["entries","user.id"]},
            {"name":"all", "type":"concatenate", "concatenate_fields":["entries","user.id"], "include_dynamic_fields":true}
        ]
    }))?;
    let ts = "2024-03-21T15:04:05.120+02:00";
    let inputs = [
        json!({
            "user.id": "café",
            "user": {"id": "007", "z": null, "x.y": [{"a": 2, "b": 1}, null]},
            "base64": ["AP+A", "Y2Fmw6k=", ""],
            "address": "192.0.2.10",
            "entries": [{"data": [-3, 7, null, [u64::MAX, ts], {"flag": false}]}, null, {}],
            "sequence": 42
        })
        .to_string(),
        r#"{"hex":["00ff80","636166C3A9",""],"address":"::ffff:c000:020a","café":true,"user":{"id":9}}"#
            .to_string(),
    ];
    let mut batch = QuickwitDocBatch::default();
    for input in &inputs {
        batch.parse(input.as_bytes())?;
    }
    let mut mapped = map_batch(&mut batch, &mapper);
    let (p1, first) = mapped.next().unwrap().1?;
    let (p2, second) = mapped.next().unwrap().1?;
    assert_ne!(p1, p2);
    fn decoded(doc: &QuickwitDoc) -> Vec<&[u8]> {
        doc.iter_fields_and_values()
            .filter_map(|(_, value)| value.as_bytes())
            .collect()
    }
    assert_eq!(
        decoded(&first),
        [b"\x00\xff\x80".as_slice(), "café".as_bytes(), b""]
    );
    assert_eq!(decoded(&first), decoded(&second));
    fn user_key(doc: &QuickwitDoc) -> &str {
        root_obj(doc)
            .iter(&doc.data.dictionary)
            .find(|(key, _)| *key == "user")
            .unwrap()
            .0
    }
    assert!(std::ptr::eq(user_key(&first), user_key(&second)));

    let schema = mapper.schema();
    for (doc, input) in [&first, &second].into_iter().zip(&inputs) {
        let mapped_fields = named_fields(doc, &schema);
        assert!(mapped_fields.contains_key(SOURCE_FIELD_NAME));
        assert!(mapped_fields.contains_key(DYNAMIC_FIELD_NAME));
        assert!(mapped_fields.contains_key(FIELD_PRESENCE_FIELD_NAME));
        assert_eq!(
            mapped_fields[DOCUMENT_SIZE_FIELD_NAME],
            [OwnedValue::U64(input.len() as u64)]
        );
    }
    let first_fields = named_fields(&first, &schema);
    // `mapped` concatenates `entries` primitives + nested `user.id` (u64 7), keeping RFC3339 as
    // text.
    assert!(first_fields["mapped"].contains(&OwnedValue::Str(ts.into())));
    assert!(first_fields["mapped"].contains(&OwnedValue::U64(7)));
    // `all` also includes dynamic primitives (`user.x.y` -> 2, 1).
    assert!(first_fields["all"].len() > first_fields["mapped"].len());
    assert!(
        !named_fields(&map_one(&mapper, r#"{"user":{"id":9}}"#)?.1, &schema)
            .contains_key(DYNAMIC_FIELD_NAME)
    );

    let strict_tb: DocMapper = serde_json::from_value(json!({
        "mode":"strict", "field_mappings":[{"name":"sequence", "type":"tie_breaker"}]
    }))?;
    assert!(
        named_fields(
            &map_one(&strict_tb, r#"{"sequence":null}"#)?.1,
            &strict_tb.schema()
        )
        .is_empty()
    );
    assert!(map_one(&strict_tb, r#"{"sequence":42}"#).is_err());
    assert!(map_one(&strict_tb, r#"{"sequence":[null]}"#).is_err());
    Ok(())
}

#[test]
fn mapped_iterators_report_exact_size() -> anyhow::Result<()> {
    fn check_exact_iter<I: ExactSizeIterator>(mut iter: I, mut visit: impl FnMut(I::Item)) {
        let mut expected = iter.len();
        assert_eq!(iter.size_hint(), (expected, Some(expected)));
        while let Some(item) = iter.next() {
            expected -= 1;
            assert_eq!(iter.len(), expected);
            assert_eq!(iter.size_hint(), (expected, Some(expected)));
            visit(item);
        }
        assert_eq!(expected, 0);
    }
    fn check_value(value: MappedValue<'_>) {
        match value.as_value() {
            ReferenceValue::Leaf(_) => {}
            ReferenceValue::Array(arr) => check_exact_iter(arr, check_value),
            ReferenceValue::Object(obj) => check_exact_iter(obj, |(_, child)| check_value(child)),
        }
    }

    let mapper: DocMapper = serde_json::from_value(json!({
        "mode": "dynamic",
        "store_source": true,
        "field_mappings": [
            {"name": "nested", "type": "object", "field_mappings": [{"name": "mapped", "type": "text"}]}
        ]
    }))?;
    let input = json!({
        "nested": {"mapped": "keep", "extra_a": [1, 2, 3], "extra_b": {"x": true, "y": []}},
        "top_dynamic": {"k1": "v1", "k2": "v2"}
    })
    .to_string();
    let (_, doc) = map_one(&mapper, &input)?;
    check_exact_iter(doc.iter_fields_and_values(), |(_, val)| check_value(val));
    Ok(())
}

#[test]
fn quickwit_doc_dict_encoded_docstore_parity() -> anyhow::Result<()> {
    let mapper: DocMapper = serde_json::from_value(json!({
        "mode": "dynamic",
        "field_mappings": [
            {"name": "Timestamp", "type": "datetime", "fast": true},
            {"name": "ServiceName", "type": "text", "tokenizer": "raw"},
            {"name": "Tags", "type": "array<text>", "tokenizer": "raw"},
            {"name": "ScopeAttributes", "type": "json"},
            {"name": "nested", "type": "object", "field_mappings": [{"name": "mapped", "type": "u64"}]}
        ]
    }))?;
    let schema = mapper.schema();

    let inputs: Vec<String> = (0..16)
        .map(|i| {
            let mut obj = match i % 4 {
                0 => json!({
                    "ScopeAttributes": {},
                    "ResourceAttributes": {
                        "k8s.pod.name": format!("pod-{}", i % 3),
                        "single_arr": ["solo"],
                        "empty_arr": [],
                        "ts_str": "2024-05-01T12:00:00Z"
                    },
                    "nested": {"mapped": i, "dyn_key": format!("dk-{}", i % 2)}
                }),
                1 => json!({
                    "ResourceAttributes": {
                        "labels": ["a", "b"],
                        "nested_objs": [{"x": 1}, {"y": "z"}]
                    }
                }),
                2 => json!({"empty_obj": {}, "flag": i % 2 == 0, "nothing": null}),
                _ => json!({"TraceId": format!("trace-{i:016}")}),
            };
            let map = obj.as_object_mut().unwrap();
            map.insert("Timestamp".into(), json!(1_700_000_000i64 + i));
            map.insert(
                "ServiceName".into(),
                json!(if i % 2 == 0 { "checkout" } else { "billing" }),
            );
            map.insert(
                "Tags".into(),
                json!(if i % 3 == 0 {
                    vec!["t1", "t2"]
                } else {
                    vec!["t1"]
                }),
            );
            obj.to_string()
        })
        .collect();

    let mut batch = QuickwitDocBatch::default();
    for input in &inputs {
        batch.parse(input.as_bytes())?;
    }
    let docs: Vec<QuickwitDoc> = map_batch(&mut batch, &mapper)
        .map(|(_, res)| res.map(|(_, doc)| doc))
        .collect::<Result<_, _>>()?;

    let fast_path_hits = docs
        .iter()
        .filter(|doc| doc.for_each_stored_path(&schema, &mut |_, _| {}))
        .count();
    assert_eq!(
        fast_path_hits, 12,
        "only nested_objs docs (4/16) should fall back; empty objects must use fast path"
    );

    let expected_docs: Vec<_> = docs.iter().map(|doc| named_fields(doc, &schema)).collect();
    let settings = tantivy::IndexSettings {
        docstore_version: tantivy::store::DocStoreVersion::DictEncoded,
        docstore_blocksize: 512,
        ..Default::default()
    };
    let mut writer = tantivy::IndexBuilder::new()
        .schema(schema.clone())
        .settings(settings)
        .single_segment_index_writer(tantivy::directory::RamDirectory::create(), 15_000_000)?;
    for doc in docs {
        writer.add_document(doc)?;
    }
    let index = writer.finalize()?;
    let searcher = index.reader()?.searcher();
    assert_eq!(searcher.num_docs(), inputs.len() as u64);

    for (doc_id, expected) in expected_docs.iter().enumerate() {
        let actual: tantivy::TantivyDocument =
            searcher.doc(tantivy::DocAddress::new(0, doc_id as u32))?;
        assert_eq!(
            named_fields(&actual, &schema),
            *expected,
            "mismatch at doc_id={doc_id}"
        );
    }
    Ok(())
}

#[test]
fn direct_parser_escapes_numbers_nesting_and_mapping_cache() -> anyhow::Result<()> {
    let mapper: DocMapper = serde_json::from_str("{}")?;
    let (_, doc) = map_one(
        &mapper,
        r#"{"k\"\\\/\b\f\n\r\t":"a\tb\nc\u0041\uD83D\uDE00","a":1,"b":{"a":2,"c":{}},"a":3}"#,
    )?;
    let obj = root_obj(&doc);
    let dict = &doc.data.dictionary;
    assert!(matches!(
        obj.get("k\"\\/\x08\x0c\n\r\t", dict),
        Some(Leaf(QuickwitLeafValue::Str("a\tb\ncA😀")))
    ));
    assert!(matches!(
        obj.get("a", dict),
        Some(Leaf(QuickwitLeafValue::U64(3)))
    ));
    assert!(matches!(
        obj.get_path(&["b".into(), "a".into()], dict),
        Some(Leaf(QuickwitLeafValue::U64(2)))
    ));

    // Duplicate key spanning a nested object using the same key name must produce the same
    // structure_hash and paths_hash as the deduplicated document.
    let mut batch = QuickwitDocBatch::default();
    batch.parse(br#"{"a":1,"b":{"a":2,"c":{}},"a":3}"#)?;
    batch.parse(br#"{"a":3,"b":{"a":2,"c":{}}}"#)?;
    assert_eq!(batch.docs[0].structure_hash, batch.docs[1].structure_hash);
    assert_eq!(batch.docs[0].paths_hash, batch.docs[1].paths_hash);

    // MappingKeyCache must invalidate cleanly when switching DocMapper instances or resetting
    // the dictionary with take_data().
    let mapper_a: DocMapper = serde_json::from_value(json!({
        "mode": "strict",
        "field_mappings": [{"name": "x", "type": "u64"}]
    }))?;
    let mapper_b: DocMapper = serde_json::from_value(json!({
        "mode": "strict",
        "field_mappings": [{"name": "y", "type": "text"}]
    }))?;
    let mut reuse_batch = QuickwitDocBatch::default();
    reuse_batch.parse(br#"{"x":42}"#)?;
    let mapped_a = reuse_batch.map_pending(&mapper_a);
    assert!(mapped_a[0].1.is_ok());
    reuse_batch.parse(br#"{"y":"ok"}"#)?;
    let mapped_b = reuse_batch.map_pending(&mapper_b);
    assert!(mapped_b[0].1.is_ok());
    let _ = reuse_batch.take_data();
    reuse_batch.parse(br#"{"y":"ok2"}"#)?;
    assert!(reuse_batch.map_pending(&mapper_b)[0].1.is_ok());

    // Invalid JSON inputs must be rejected without corrupting batch state.
    let mut err_batch = QuickwitDocBatch::default();
    for bad in [
        &b"{\"a\":01}"[..],
        b"{\"a\":-01}",
        b"{\"a\":1.}",
        b"{\"a\":1e}",
        b"{\"a\":1e+}",
        b"{\"a\":1e500}",
        b"{\"a\":\"\x01\"}",
        b"{\"a\":\"\\uD800\"}",
        b"{\"a\":\"\\uDC00\"}",
        b"{\"a\":\"\\uD800\\u0041\"}",
        b"{\"a\":\"\\x\"}",
        b"{\"a\":\xff}",
        b"{\"a\":true,}",
        b"{\"a\":[1,]}",
    ] {
        assert!(err_batch.parse(bad).is_err(), "{bad:?}");
    }
    let deep = format!(
        "{}{}",
        "{\"a\":".repeat(1030),
        "1".to_string() + &"}".repeat(1030)
    );
    assert!(err_batch.parse(deep.as_bytes()).is_err());
    // Batch remains usable after errors.
    err_batch.parse(br#"{"ok":1}"#)?;
    assert_eq!(err_batch.docs.len(), 1);
    Ok(())
}
