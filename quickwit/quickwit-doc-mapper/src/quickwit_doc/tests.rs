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

fn map_one(mapper: &DocMapper, input: &str) -> Result<(u64, QuickwitDoc), crate::DocParsingError> {
    let mut batch = QuickwitDocBatch::default();
    batch.parse(input.as_bytes()).unwrap();
    batch.map(mapper).next().unwrap().1
}

fn assert_parity(mapper: &DocMapper, input: &str) -> BTreeMap<String, Vec<OwnedValue>> {
    let (expected_partition, expected_doc) = mapper.doc_from_json_str(input).unwrap();
    let (partition, mapped_doc) = map_one(mapper, input).unwrap();
    assert_eq!(partition, expected_partition, "{input}");
    let schema = mapper.schema();
    let mapped_fields = named_fields(&mapped_doc, &schema);
    assert_eq!(
        mapped_fields,
        named_fields(&expected_doc, &schema),
        "{input}"
    );
    mapped_fields
}

fn assert_error_parity(mapper: &DocMapper, input: &str) {
    let expected = mapper.doc_from_json_str(input).unwrap_err();
    let actual = map_one(mapper, input).unwrap_err();
    assert_eq!(actual.to_string(), expected.to_string(), "{input}");
}

#[test]
fn batch_shares_entries_and_rolls_back_errors() -> anyhow::Result<()> {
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
    batch.push_plain_text("tag")?;

    let lens: Vec<usize> = batch.docs.iter().map(|(len, _, _, _)| *len).collect();
    assert_eq!(lens, [first.len(), second.len(), 300, 3]);
    let doc_obj = |idx: usize| decode_root_object(batch.data.nodes.get(batch.docs[idx].1));
    let dict = &batch.data.dictionary;
    // Object keys are deduplicated and rejected parses roll back their keys.
    assert!(dict.lookup_key_id("secret").is_none());
    let value_key_id = doc_obj(1).entries().next().unwrap().0;
    assert_eq!(doc_obj(2).entries().next().unwrap().0, value_key_id);
    assert_eq!(dict.get_str(value_key_id), "value");
    // Short string values are interned and deduplicated across docs.
    let mut tag_id = None;
    for (idx, key) in [(1, "value"), (2, "value"), (3, "plain_text")] {
        let Some(Leaf(QuickwitLeafValue::String(val_id))) = doc_obj(idx).get(key, dict) else {
            panic!("expected interned string value for doc {idx}.{key}");
        };
        assert_eq!(dict.get_str(val_id), "tag");
        if let Some(prev) = tag_id {
            assert_eq!(val_id, prev);
        } else {
            tag_id = Some(val_id);
        }
    }

    // Rejected mapping rolls back only newly interned binary entries.
    let mapper: DocMapper = serde_json::from_value(json!({"field_mappings":[
        {"name":"data","type":"array<bytes>","input_format":"hex"}
    ]}))?;
    let mut batch = QuickwitDocBatch::default();
    let invalid = br#"{"data":["ff","aa","invalid"]}"#;
    batch.parse(br#"{"data":"ff"}"#)?;
    batch.parse(invalid)?;
    batch.parse(br#"{"data":"cc"}"#)?;
    let mut mapped = batch.map(&mapper);
    let (_, first) = mapped.next().unwrap().1?;
    let (len, error) = mapped.next().unwrap();
    assert_eq!(len, invalid.len());
    assert!(matches!(error, Err(crate::DocParsingError::ValueError(path, _)) if path == "data"));
    let (_, last) = mapped.next().unwrap().1?;
    assert!(std::ptr::eq(first.dictionary(), last.dictionary()));
    let Some(Leaf(QuickwitLeafValue::String(text_id))) =
        last.as_object().get("data", last.dictionary())
    else {
        panic!("expected original hex text");
    };
    assert_eq!(last.dictionary().get_bytes(text_id + 1), &[0xff]);
    assert_eq!(last.dictionary().get_bytes(text_id + 2), &[0xcc]);

    // Reusing the batch starts fresh storage; long values are stored inline while long keys
    // deduplicate.
    let long_key = "k".repeat(300);
    let long_val = "v".repeat(300);
    let bad_long = format!(r#"{{"bad":"{long_val}",}}"#);
    assert!(batch.parse(bad_long.as_bytes()).is_err());
    let dup_long_key = format!(r#"{{"{long_key}":"first","{long_key}":"{long_val}"}}"#);
    batch.parse(dup_long_key.as_bytes())?;
    let second_doc = batch.map(&mapper).next().unwrap().1?.1;
    assert!(!std::ptr::eq(first.dictionary(), second_doc.dictionary()));
    let entries: Vec<_> = second_doc
        .as_object()
        .iter(second_doc.dictionary())
        .collect();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].0, long_key);
    assert!(matches!(
        entries[0].1,
        Leaf(QuickwitLeafValue::InlineString(text)) if text == long_val
    ));
    Ok(())
}

#[test]
fn dictionary_truncate_and_deserialization() {
    let mut dict = ByteDictionary::default();
    let first = dict.intern_str("first").unwrap();
    let checkpoint = dict.len();
    let removed = dict.intern_str("removed").unwrap();
    dict.truncate(checkpoint);
    let binary = dict.intern(&[0xff]).unwrap();
    assert_eq!(binary, removed);
    assert_eq!(dict.get_str(first), "first");
    let text = dict.intern_str("☃").unwrap();
    assert_eq!(dict.get_str(text), "☃");
    assert_eq!(dict.get_bytes(binary), &[0xff]);

    let empty_mapper: DocMapper = serde_json::from_str("{}").unwrap();
    let (_, doc) = map_one(
        &empty_mapper,
        r#"{"first":1,"custom":{"k":false,"k":true},"values":[-1,2,1.5,-0.0,null],"custom.k":false,"first":null}"#,
    )
    .unwrap();
    let keys: Vec<_> = doc
        .as_object()
        .iter(doc.dictionary())
        .map(|(k, _)| k)
        .collect();
    assert_eq!(keys, ["first", "custom", "values", "custom.k"]);
    assert!(matches!(
        doc.get_path(&["custom".into(), "k".into()]),
        Some(Leaf(QuickwitLeafValue::Bool(true)))
    ));
    assert!(matches!(
        doc.get_path(&["custom.k".into()]),
        Some(Leaf(QuickwitLeafValue::Bool(false)))
    ));
    let Some(QuickwitValue::Array(items)) = doc.get_path(&["values".into()]) else {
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

    // Wide objects (>= 256 keys) keep the last value for duplicate keys in sorted order.
    let fields = (0..512).map(|i| format!(r#""k{i}":{i}"#)).join(",");
    let (_, wide) = map_one(
        &empty_mapper,
        &format!(r#"{{{fields},"k0":true,"k511":true}}"#),
    )
    .unwrap();
    assert_eq!(wide.as_object().len(), 512);
    for key in ["k0", "k511"] {
        assert!(matches!(
            wide.get_path(&[key.into()]),
            Some(Leaf(QuickwitLeafValue::Bool(true)))
        ));
    }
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
    let (_, doc) = batch.map(&mapper).last().unwrap().1.unwrap();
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
        assert_eq!(routing.eval_hash(&doc), routing.eval_hash(&json), "{expr}");
    }
}

#[test]
fn scalar_types_coercion_and_errors_match_json_mapper() {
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
    for input in [
        r#"{"i64":-1,"u64":"18446744073709551615","f64":"-1.25e2","bool":true,"text":"hi"}"#,
        r#"{"i64":"42","i64_strict":1,"u64":0,"f64":-0.0,"ip":"127.0.0.1","b64":"aGVsbG8="}"#,
        r#"{"hex":"00fF","ts":"2012-05-21T12:09:14.123456789Z","ts_fmt":"2025/01/30"}"#,
        r#"{"ts":1700000000123456789,"json":{"a":[null,-1,0,18446744073709551615,"2020-08-01T06:30:10.123456789+04:30","2262-04-11T23:47:16.854775808Z"]}}"#,
        r#"{"i64":null,"nested":null}"#,
        r#"{"nested":[null]}"#,
        r#"{"nested":{"ips":["2001:db8::1",null,"127.0.0.1"]}}"#,
    ] {
        assert_parity(&mapper, input);
    }
    for invalid in [
        r#"{"i64_strict":"42"}"#,
        r#"{"i64_strict":1.0}"#,
        r#"{"i64":18446744073709551615}"#,
        r#"{"i64":[1]}"#,
        r#"{"u64":-1}"#,
        r#"{"bool":"true"}"#,
        r#"{"ip":"bad"}"#,
        r#"{"b64":"*"}"#,
        r#"{"hex":"xyz"}"#,
        r#"{"ts":true}"#,
        r#"{"json":"not-an-object"}"#,
        r#"{"nested":false}"#,
        r#"{"nested":{"ips":["::1","bad"]}}"#,
        r#"{"nested":{"unknown":1}}"#,
        r#"{"unknown":1}"#,
    ] {
        assert_error_parity(&mapper, invalid);
    }
}

#[test]
fn stored_source_dynamic_concatenate_and_batch_dedup() -> anyhow::Result<()> {
    fn decoded(doc: &QuickwitDoc) -> Vec<&[u8]> {
        doc.iter_fields_and_values()
            .filter_map(|(_, value)| value.as_bytes())
            .collect()
    }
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
    let mut mapped = batch.map(&mapper);
    let (p1, first) = mapped.next().unwrap().1?;
    let (p2, second) = mapped.next().unwrap().1?;
    let (base64, hex) = (decoded(&first), decoded(&second));
    assert_eq!(base64, [b"\x00\xff\x80".as_slice(), "café".as_bytes(), b""]);
    assert_eq!(base64, hex);
    fn user_key(doc: &QuickwitDoc) -> &str {
        doc.as_object()
            .iter(doc.dictionary())
            .find(|(key, _)| *key == "user")
            .unwrap()
            .0
    }
    assert!(std::ptr::eq(user_key(&first), user_key(&second)));

    for ((partition, doc), input) in [(p1, first), (p2, second)].iter().zip(&inputs) {
        let (expected_partition, expected_doc) = mapper.doc_from_json_str(input)?;
        assert_eq!(*partition, expected_partition);
        let mapped_fields = named_fields(doc, &mapper.schema());
        assert_eq!(mapped_fields, named_fields(&expected_doc, &mapper.schema()));
        assert!(mapped_fields.contains_key(SOURCE_FIELD_NAME));
        assert!(mapped_fields.contains_key(DYNAMIC_FIELD_NAME));
        assert!(mapped_fields.contains_key(FIELD_PRESENCE_FIELD_NAME));
        assert_eq!(
            mapped_fields[DOCUMENT_SIZE_FIELD_NAME],
            [OwnedValue::U64(input.len() as u64)]
        );
    }
    assert!(!assert_parity(&mapper, r#"{"user":{"id":9}}"#).contains_key(DYNAMIC_FIELD_NAME));

    let strict_tb: DocMapper = serde_json::from_value(json!({
        "mode":"strict", "field_mappings":[{"name":"sequence", "type":"tie_breaker"}]
    }))?;
    assert!(assert_parity(&strict_tb, r#"{"sequence":null}"#).is_empty());
    assert_error_parity(&strict_tb, r#"{"sequence":42}"#);
    assert_error_parity(&strict_tb, r#"{"sequence":[null]}"#);
    Ok(())
}

#[test]
fn mapped_iterators_report_exact_size() -> anyhow::Result<()> {
    let mapper: DocMapper = serde_json::from_value(json!({
        "mode": "dynamic",
        "store_source": true,
        "field_mappings": [
            {
                "name": "nested",
                "type": "object",
                "field_mappings": [
                    {"name": "mapped", "type": "text"}
                ]
            }
        ]
    }))?;
    let input = json!({
        "nested": {
            "mapped": "keep",
            "extra_a": [1, 2, 3],
            "extra_b": {"x": true, "y": []}
        },
        "top_dynamic": {"k1": "v1", "k2": "v2"}
    })
    .to_string();
    let mut batch = QuickwitDocBatch::default();
    batch.parse(input.as_bytes())?;
    let (_, doc) = batch.map(&mapper).next().unwrap().1?;
    let schema = mapper.schema();

    let mut fields = doc.iter_fields_and_values();
    let total_fields = fields.len();
    assert_eq!(fields.size_hint(), (total_fields, Some(total_fields)));
    let mut seen_fields = 0;
    while let Some((field, value)) = fields.next() {
        seen_fields += 1;
        let rem = total_fields - seen_fields;
        assert_eq!(fields.len(), rem);
        assert_eq!(fields.size_hint(), (rem, Some(rem)));

        let field_name = schema.get_field_name(field);
        if field_name == DYNAMIC_FIELD_NAME {
            let mut dyn_obj = value.as_object().unwrap();
            assert_eq!(dyn_obj.len(), 2);
            assert_eq!(dyn_obj.size_hint(), (2, Some(2)));
            let mut seen = 0;
            while let Some((key, child)) = dyn_obj.next() {
                seen += 1;
                assert_eq!(dyn_obj.len(), 2 - seen);
                if key == "nested" {
                    // PartialObject projection: only `extra_a` and `extra_b` remain dynamic.
                    let mut partial = child.as_object().unwrap();
                    assert_eq!(partial.len(), 2);
                    assert_eq!(partial.size_hint(), (2, Some(2)));
                    let mut p_seen = 0;
                    while let Some((pkey, pval)) = partial.next() {
                        p_seen += 1;
                        assert_eq!(partial.len(), 2 - p_seen);
                        if pkey == "extra_a" {
                            let mut arr = pval.as_array().unwrap();
                            assert_eq!(arr.len(), 3);
                            assert_eq!(arr.size_hint(), (3, Some(3)));
                            assert!(arr.next().is_some());
                            assert_eq!(arr.len(), 2);
                            assert_eq!(arr.count(), 2);
                        } else if pkey == "extra_b" {
                            let mut enc = pval.as_object().unwrap();
                            assert_eq!(enc.len(), 2);
                            assert_eq!(enc.size_hint(), (2, Some(2)));
                            assert!(enc.next().is_some());
                            assert_eq!(enc.len(), 1);
                            assert_eq!(enc.count(), 1);
                        }
                    }
                } else if key == "top_dynamic" {
                    let enc = child.as_object().unwrap();
                    assert_eq!(enc.len(), 2);
                    assert_eq!(enc.count(), 2);
                }
            }
        }
    }
    assert_eq!(seen_fields, total_fields);

    // Round-trip through Tantivy's StoreWriter to exercise BinaryValueSerializer directly.
    let index = tantivy::Index::create_in_ram(schema.clone());
    let mut writer: tantivy::IndexWriter<QuickwitDoc> =
        index.writer_with_num_threads(1, 15_000_000)?;
    writer.add_document(doc)?;
    writer.commit()?;
    let reader = index.reader()?;
    let searcher = reader.searcher();
    let stored: tantivy::TantivyDocument = searcher.doc(tantivy::DocAddress::new(0, 0))?;
    let (_, expected_doc) = mapper.doc_from_json_str(&input)?;
    assert_eq!(
        named_fields(&stored, &schema),
        named_fields(&expected_doc, &schema)
    );
    Ok(())
}

#[test]
fn quickwit_doc_dict_encoded_docstore_parity() -> anyhow::Result<()> {
    let mapper: DocMapper = serde_json::from_value(json!({
        "mode": "dynamic",
        "field_mappings": [
            {"name": "Timestamp", "type": "datetime", "fast": true},
            {"name": "SeverityNumber", "type": "u64", "fast": true},
            {"name": "SeverityText", "type": "text", "tokenizer": "raw"},
            {"name": "ServiceName", "type": "text", "tokenizer": "raw"},
            {"name": "Body", "type": "text"},
            {"name": "Tags", "type": "array<text>", "tokenizer": "raw"},
            {"name": "ScopeAttributes", "type": "json"},
            {"name": "nested", "type": "object", "field_mappings": [
                {"name": "mapped", "type": "u64"}
            ]}
        ]
    }))?;
    let schema = mapper.schema();

    let inputs: Vec<String> = (0..120)
        .map(|i| {
            let extra = match i % 4 {
                0 => json!({
                    "TraceId": format!("trace-{i:032}"),
                    "SpanId": format!("span-{i:016}"),
                    "ScopeAttributes": {},
                    "ResourceAttributes": {
                        "k8s.pod.name": format!("pod-{}", i % 5),
                        "k8s.namespace": "prod",
                        "single_arr": ["solo"],
                        "empty_arr": [],
                        "ts_str": "2024-05-01T12:00:00Z"
                    },
                    "nested": {"mapped": i, "dyn_key": format!("dk-{}", i % 3)}
                }),
                1 => json!({
                    "TraceId": format!("trace-{i:032}"),
                    "SpanId": format!("span-{i:016}"),
                    "ResourceAttributes": {
                        "k8s.pod.name": format!("pod-{}", i % 5),
                        "labels": ["a", "b", "c"],
                        "nested_objs": [{"x": 1}, {"y": "z"}]
                    }
                }),
                2 => json!({
                    "TraceId": format!("trace-{i:032}"),
                    "empty_obj": {},
                    "flag": i % 2 == 0,
                    "nothing": null
                }),
                _ => json!({
                    "TraceId": format!("trace-{i:032}"),
                    "SpanId": format!("span-{i:016}")
                }),
            };
            let mut obj = extra.as_object().unwrap().clone();
            obj.insert("Timestamp".to_string(), json!(1_700_000_000i64 + i));
            obj.insert("SeverityNumber".to_string(), json!(9u64));
            obj.insert("SeverityText".to_string(), json!("INFO"));
            obj.insert(
                "ServiceName".to_string(),
                json!(if i % 2 == 0 { "checkout" } else { "billing" }),
            );
            obj.insert("Body".to_string(), json!(format!("request handled #{i}")));
            if i % 3 == 0 {
                obj.insert("Tags".to_string(), json!(["t1", "t2"]));
            } else {
                obj.insert("Tags".to_string(), json!(["t1"]));
            }
            serde_json::Value::Object(obj).to_string()
        })
        .collect();

    let mut batch = QuickwitDocBatch::default();
    for input in &inputs {
        batch.parse(input.as_bytes())?;
    }
    let docs: Vec<QuickwitDoc> = batch
        .map(&mapper)
        .map(|(_, res)| res.map(|(_, doc)| doc))
        .collect::<Result<_, _>>()?;

    let mut fast_path_hits = 0usize;
    for doc in &docs {
        if doc.for_each_stored_path(&schema, &mut |_, _| {}) {
            fast_path_hits += 1;
        }
    }
    assert_eq!(
        fast_path_hits, 90,
        "only nested_objs docs (30/120) should fall back; empty objects must use fast path"
    );

    let settings = tantivy::IndexSettings {
        docstore_version: tantivy::store::DocStoreVersion::DictEncoded,
        docstore_blocksize: 4_096,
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
    let reader = index.reader()?;
    let searcher = reader.searcher();
    assert_eq!(searcher.num_docs(), inputs.len() as u64);

    for (doc_id, input) in inputs.iter().enumerate() {
        let actual: tantivy::TantivyDocument =
            searcher.doc(tantivy::DocAddress::new(0, doc_id as u32))?;
        let (_, expected) = mapper.doc_from_json_str(input)?;
        assert_eq!(
            named_fields(&actual, &schema),
            named_fields(&expected, &schema),
            "mismatch at doc_id={doc_id}"
        );
    }
    Ok(())
}
