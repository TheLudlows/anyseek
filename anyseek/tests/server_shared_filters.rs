use anyseek::record::RecordSearch;
#[path = "common/records.rs"] mod records;
use anyseek::record::{RecordPartition, RecordQuery};

// A closer excluded vector must not consume the filtered result window.
use anyseek::server::api_types::SearchRequestObject;
use anyseek::{
    index::{
        Clustering, Document, FrequentwordType, IndexMetaObject, LexicalSimilarity, NgramSet,
        SchemaField, StopwordType, TokenizerType,
        },

    vector::{Embedding, Inference, Precision, Quantization},
    vector_similarity::VectorSimilarity,
};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    fs,
    time::Duration,
};

fn schema() -> Vec<SchemaField> {
    let mut value = json!([
        {"field":"body","field_type":"Text","store":true,"index_lexical":true},
        {"field":"vector","field_type":"Json","store":true,"index_lexical":false,"index_vector":true},
        {"field":"label","field_type":"Int","store":true,"index_lexical":false,"facet":true},
        {"field":"category","field_type":"String","store":true,"index_lexical":false,"facet":true},
        {"field":"category_unstored","field_type":"String","store":false,"index_lexical":false,"facet":true},
        {"field":"tags","field_type":"StringSet","store":true,"index_lexical":false,"facet":true},
        {"field":"tags_unstored","field_type":"StringSet","store":false,"index_lexical":false,"facet":true},
        {"field":"price","field_type":"Float","store":false,"index_lexical":false,"facet":true},
        {"field":"date","field_type":"Timestamp","store":false,"index_lexical":false,"facet":true}
    ]);
    for kind in ["Int", "Float"] {
        value.as_array_mut().unwrap().push(json!({"field":kind.to_lowercase(),"field_type":kind,"store":false,"index_lexical":false,"facet":true}));
    }
    serde_json::from_value(value).unwrap()
}
fn doc(i: usize) -> Document {
    let category = if i < 16 { "blocked" } else { "allowed" };
    let mut value = json!({"body":if i%2==0 {"common alpha"} else {"common beta"},
        "vector":[1.0, i as f32 / 24.0, 0.0], "label":i, "category":category,
        "category_unstored":category,"tags":["all",if i%2==0 {"even"} else {"odd"}],
        "tags_unstored":["all",if i%2==0 {"even"} else {"odd"}],"price":i as f64,"date":i as i64});
    for kind in ["int", "float"] {
        value[kind] = json!(i);
    }
    serde_json::from_value(value).unwrap()
}
fn mode(name: &str, ann: Value) -> Value {
    if name == "Lexical" {
        json!(name)
    } else {
        json!({name:{"ann_mode":ann,"similarity_threshold":null}})
    }
}
async fn try_query(
    index: &RecordPartition,
    name: &str,
    filter: Value,
    length: usize,
    ann: Value,
) -> Result<RecordSearch, anyseek::record::RecordError> {
    let r: SearchRequestObject = serde_json::from_value(json!({"query":"common", "length":length,
        "filter":filter}))
    .unwrap();
    index.query(RecordQuery {text:r.query_string.clone(),vector:if name == "Lexical" {
                None
            } else {
                Some(Embedding::F32(vec![1., 0., 0.]))
            },query_type:r.query_type(),mode:serde_json::from_value(mode(name, ann.clone())).unwrap(),offset:r.offset,length:r.length,result_type:r.result_type(),fields:r.field_filter,filters:r.facet_filter,sort:r.result_sort,temporal:None}).await
}
async fn query(index: &RecordPartition, mode: &str, filter: Value, length: usize, ann: Value) -> RecordSearch {try_query(index,mode,filter,length,ann).await.unwrap()}
async fn labels(result: &RecordSearch) -> Vec<usize> {
    result.hits.iter().map(|hit| hit.record.document.as_ref().unwrap()["label"].as_u64().unwrap() as usize).collect()
}
async fn check(index: &RecordPartition, removed: &[usize]) {
    let mut cases = vec![
        (
            json!([{"String":{"field":"category","filter":["allowed"]}}]),
            (16..24).collect::<Vec<_>>(),
        ),
        (
            json!([{"String":{"field":"category_unstored","filter":["allowed"]}}]),
            (16..24).collect(),
        ),
        (
            json!([{"StringSet":{"field":"tags","filter":["even"]}}]),
            (0..24).filter(|i| i % 2 == 0).collect(),
        ),
        (
            json!([{"StringSet":{"field":"tags_unstored","filter":["even"]}}]),
            (0..24).filter(|i| i % 2 == 0).collect(),
        ),
        (
            json!([{"Float":{"field":"price","filter":{"start":20.,"end":24.}}}]),
            (20..24).collect(),
        ),
        (
            json!([{"Timestamp":{"field":"date","filter":{"start":20,"end":24}}}]),
            (20..24).collect(),
        ),
        (
            json!([{"Int":{"field":"label","filter":{"start":23,"end":24}}}]),
            vec![23],
        ),
        (
            json!([{"String":{"field":"category","filter":["absent"]}}]),
            vec![],
        ),
        (
            json!([{"String":{"field":"category","filter":[]}}]),
            vec![],
        ),
        (
            json!([{"Int":{"field":"label","filter":{"start":20,"end":20}}}]),
            vec![],
        ),
        (
            json!([{"String":{"field":"category","filter":["allowed"]}},
            {"StringSet":{"field":"tags","filter":["even"]}},
            {"Timestamp":{"field":"date","filter":{"start":20,"end":24}}}]),
            vec![20, 22],
        ),
        // Multiple predicates for the same field are ANDed, rather than overwritten.
        (
            json!([{"Int":{"field":"label","filter":{"start":16,"end":24}}},
            {"Int":{"field":"label","filter":{"start":20,"end":22}}}]),
            vec![20, 21],
        ),
    ];
    for kind in ["Int", "Float"] {
        cases.push((
            json!([{kind:{"field":kind.to_lowercase(),"filter":{"start":20,"end":24}}}]),
            (20..24).collect(),
        ));
    }
    cases.push((
        json!([{"StringSet":{"field":"tags","filter":["all_even"]}}]),
        vec![],
    ));
    for (filter, eligible) in cases {
        let eligible: HashSet<_> = eligible
            .into_iter()
            .filter(|i| !removed.contains(i))
            .collect();
        for name in ["Lexical", "Vector", "Hybrid"] {
            let r = query(index, name, filter.clone(), 30, json!("All")).await;
            let actual: HashSet<_> = labels(&r).await.into_iter().collect();
            assert_eq!(actual, eligible, "{name} {filter}");
            let ann_modes = if name == "Lexical" {
                vec![json!("All")]
            } else {
                vec![json!("All"), json!({"Nprobe":1})]
            };
            for ann in ann_modes {
                let r = query(index, name, filter.clone(), 3, ann).await;
                let actual = labels(&r).await;
                assert_eq!(
                    actual.len(),
                    eligible.len().min(3),
                    "{name} {filter}"
                );
                assert!(actual.iter().all(|i| eligible.contains(i)));
            }
        }
    }
}

async fn check_request_contract(index: &RecordPartition) {
    for bad in [
        json!([{"Int":{"field":"absent","filter":{"start":0,"end":1}}}]),
        json!([{"Float":{"field":"category","filter":{"start":0.,"end":1.}}}]),
        json!([{"String":{"field":"body","filter":["common"]}}]),
        json!([{"Timestamp":{"field":"date","filter":{"start":2,"end":1}}}]),
    ] {
        for name in ["Lexical", "Vector", "Hybrid"] {
            assert!(matches!(try_query(index, name, bad.clone(), 3, json!("All")).await,
                Err(anyseek::record::RecordError::Rejected(message)) if message.contains("facet_filter")));
        }
    }
    for name in ["Lexical", "Vector", "Hybrid"] {
        let request = || RecordQuery {
            text: "common".into(), vector: (name != "Lexical").then(|| Embedding::F32(vec![1.,0.,0.])),
            mode: serde_json::from_value(mode(name, json!("All"))).unwrap(),
            query_type: anyseek::search::QueryType::Union, offset: 0, length: 30,
            result_type: anyseek::search::ResultType::TopkCount,
            fields: vec![], filters: vec![], sort: vec![], temporal: None,
        };
        let valid = if name == "Vector" { "vector" } else { "body" };
        let mut cases = vec![(vec![], true), (vec![valid], true),
            (vec!["missing"], false), (vec![valid, "missing"], false),
            (vec!["label"], false)];
        if name == "Hybrid" {
            cases.extend([(vec!["vector"], true), (vec!["body", "vector"], true)]);
        } else {
            cases.push((vec![if name == "Vector" { "body" } else { "vector" }], false));
        }
        for (fields, valid) in cases {
            let mut query = request();
            query.fields = fields.iter().map(|field| (*field).into()).collect();
            let result = index.query(query).await;
            if valid { assert_eq!(result.unwrap().hits.len(), 24, "{name} {fields:?}"); }
            else { assert!(matches!(result, Err(anyseek::record::RecordError::Rejected(_))), "{name} {fields:?}: {result:?}"); }
        }
        for field in ["missing", "body", "vector"] {
            let mut query = request();
            query.sort = ["_id", field].map(|field| anyseek::search::ResultSort {
                field: field.into(), order: anyseek::search::SortOrder::Ascending,
            }).to_vec();
            assert!(matches!(index.query(query).await, Err(anyseek::record::RecordError::Rejected(_))));
        }
    }

}

#[tokio::test]
async fn shared_filters_before_topk_realtime_commit_reopen_update_delete() {
    let path = std::env::temp_dir().join(format!(
        "anyseek-shared-filters-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&path);
    let meta = IndexMetaObject {
        name: "shared_filters".into(),
        lexical_similarity: LexicalSimilarity::Bm25f,
        tokenizer: TokenizerType::TantivySimpleV1,
    text_normalization: anyseek::index::TextNormalization::None,
    field_length_normalization: anyseek::index::FieldLengthNormalization::Shared,
        stop_words: StopwordType::None,
        frequent_words: FrequentwordType::None,
        ngram_indexing: NgramSet::SingleTerm as u8,
        clustering: Clustering::None,
        inference: Inference::External {
            dimensions: 3,
            precision: Precision::F32,
            quantization: Quantization::None,
            similarity: VectorSimilarity::Cosine,
        },
    };
    let index = records::create(&path, meta, (&schema()).to_vec()).await;
    records::insert(&index, (0..24).map(doc).collect())
        .await
        .unwrap();
    for attempt in 0..300 {
        let r = query(&index, "Lexical", json!([]), 30, json!("All")).await;
        if r.hits.len() == 24 {
            break;
        }
        assert!(attempt < 299, "index queue did not finish");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    check_request_contract(&index).await;
    check(&index, &[]).await;
    // Deleted uncommitted vectors must not enter the candidate heap.
    let all = query(&index, "Lexical", json!([]), 30, json!("All")).await;
    let map: HashMap<_, _> = labels(&all)
        .await
        .into_iter()
        .zip(all.hits.iter().map(|hit| hit.record.record_id.parse::<usize>().unwrap()))
        .collect();
    records::delete(&index, vec![map[&23]]).await;
    check(&index, &[23]).await;
    index.compact_journal().await.unwrap();
    check(&index, &[23]).await;
    records::delete(&index, vec![map[&22]]).await;
    records::update(&index, map[&21], doc(25)).await;
    index.compact_journal().await.unwrap();
    // Updated/deleted IDs do not retain old metadata or old vectors.
    for name in ["Lexical", "Vector", "Hybrid"] {
        let r = query(
            &index,
            name,
            json!([{"Int":{"field":"label","filter":{"start":21,"end":24}}}]),
            30,
            json!("All"),
        )
        .await;
        assert!(labels(&r).await.is_empty());
        let r = query(
            &index,
            name,
            json!([{"Int":{"field":"label","filter":{"start":25,"end":26}}}]),
            3,
            json!("All"),
        )
        .await;
        assert_eq!(labels(&r).await, vec![25]);
    }

    drop(index);
    let index = RecordPartition::open(&path, records::JOURNAL_LIMIT).await.unwrap();
    for name in ["Lexical", "Vector", "Hybrid"] {
        let r = query(
            &index,
            name,
            json!([{"Int":{"field":"label","filter":{"start":25,"end":26}}}]),
            3,
            json!("All"),
        )
        .await;
        assert_eq!(labels(&r).await, vec![25]);
    }

    drop(index);
    fs::remove_dir_all(path).unwrap();

}

fn meta() -> IndexMetaObject {
    IndexMetaObject {
        name: "shared_filters".into(),
        lexical_similarity: LexicalSimilarity::Bm25f,
        tokenizer: TokenizerType::TantivySimpleV1,
        text_normalization: anyseek::index::TextNormalization::None,
        field_length_normalization: anyseek::index::FieldLengthNormalization::Shared,
        stop_words: StopwordType::None,
        frequent_words: FrequentwordType::None,
        ngram_indexing: NgramSet::SingleTerm as u8,
        clustering: Clustering::None,
        inference: Inference::External {
            dimensions: 3,
            precision: Precision::F32,
            quantization: Quantization::None,
            similarity: VectorSimilarity::Cosine,
        },
    }
}

#[tokio::test]
async fn filtered_quantization_metrics_and_cluster_limits() {
    for metric in [
        VectorSimilarity::Cosine,
        VectorSimilarity::Dot,
        VectorSimilarity::Euclidean,
    ] {
        for (precision, quantization) in [
            (Precision::F32, Quantization::None),
            (Precision::F32, Quantization::ScalarQuantizationI8),
            (Precision::F32, Quantization::TurboQuantI8),
            (Precision::I8, Quantization::None),
        ] {
            let path = std::env::temp_dir().join(format!(
                "anyseek-filter-matrix-{}-{metric}-{precision}-{quantization}",
                std::process::id()
            ));
            let _ = fs::remove_dir_all(&path);
            let mut config = meta();
            config.clustering = Clustering::Fixed(3);
            config.inference = Inference::External {
                dimensions: 3,
                precision,
                quantization,
                similarity: metric,
            };
            let mut vector_schema = schema();
            vector_schema.push(serde_json::from_value(json!({"field":"other_vector","field_type":"Json","store":false,"index_lexical":false,"index_vector":true})).unwrap());
            let index = records::create(&path, config, (&vector_schema).to_vec()).await;
            let mut docs: Vec<_> = (0..24).map(doc).collect();
            for (i, d) in docs.iter_mut().enumerate() {
                d.insert(
                    "other_vector".into(),
                    if precision == Precision::I8 {
                        json!([24, 0, 0])
                    } else {
                        json!([1., 0., 0.])
                    },
                );
                if precision == Precision::I8 {
                    d.insert("vector".into(), json!([24, i, 0]));
                }
            }
            records::insert(&index, docs).await.unwrap();
            index.compact_journal().await.unwrap();
            let predicate = json!([{"String":{"field":"category","filter":["allowed"]}}]);
            for name in ["Vector", "Hybrid"] {
                for ann in [
                    json!("All"),
                    json!({"Nprobe":1}),
                    json!({"NprobeSimilaritythreshold":[3,if metric==VectorSimilarity::Euclidean {1000.0} else {-1000.0}]}),
                    json!({"Similaritythreshold":if metric==VectorSimilarity::Euclidean {1000.0} else {-1000.0}}),
                ] {
                    let r:SearchRequestObject=serde_json::from_value(json!({"query":"common","length":3,"filter":predicate,"search_fields":["vector"]})).unwrap();
                    let embedding = if precision == Precision::I8 {
                        Embedding::I8(vec![24, 0, 0])
                    } else {
                        Embedding::F32(vec![1., 0., 0.])
                    };
                    let result = index.query(RecordQuery {text:r.query_string.clone(),vector:Some(embedding),query_type:r.query_type(),mode:serde_json::from_value(mode(name, ann.clone())).unwrap(),offset:0,length:r.length,result_type:r.result_type(),fields:r.field_filter,filters:r.facet_filter,sort:vec![],temporal:None}).await.unwrap();
                    let actual = labels(&result).await;
                    assert!(
                        actual.iter().all(|i| *i >= 16 && *i < 24),
                        "{name} {metric} {precision} {quantization} {ann}"
                    );
                    if ann != json!({"Nprobe":1}) {
                        assert_eq!(
                            actual.len(),
                            3,
                            "{name} {metric} {precision} {quantization} {ann}"
                        );
                    }
                    if name == "Vector"
                        && metric == VectorSimilarity::Cosine
                        && precision == Precision::F32
                        && quantization == Quantization::None
                        && ann == json!("All")
                    {
                        assert_eq!(actual, vec![16, 17, 18]);
                    }
                }
            }
            if metric == VectorSimilarity::Cosine && precision == Precision::F32 && quantization == Quantization::None {
                // Metadata decisions from ANN cover only the rows it visited.
                // A matching row with no vector must still enter through lexical recall.
                let mut lexical_only = doc(24);
                lexical_only.remove("vector");
                records::insert(&index, vec![lexical_only]).await.unwrap();
                let result = query(&index, "Hybrid", predicate, 30, json!({"Nprobe":1})).await;
                let mut actual = labels(&result).await;
                actual.sort_unstable();
                assert_eq!(actual, (16..=24).collect::<Vec<_>>());
                let hit = result.hits.iter().find(|hit| {
                    hit.record.document.as_ref().unwrap()["label"] == 24
                }).unwrap();
                assert_eq!(hit.channels.len(), 1);
                assert_eq!(hit.channels[0].channel, "lexical");
            }
            records::clear(&index).await;
            let mut replacement = doc(1);
            replacement.insert(
                "other_vector".into(),
                if precision == Precision::I8 {
                    json!([24, 0, 0])
                } else {
                    json!([1., 0., 0.])
                },
            );
            if precision == Precision::I8 {
                replacement.insert("vector".into(), json!([24, 1, 0]));
            }
            records::insert(&index, vec![replacement]).await.unwrap();
            index.compact_journal().await.unwrap();
            // The set dictionary reuses ID 0 after clear; old memberships must not survive.
            let r:SearchRequestObject=serde_json::from_value(json!({"query":"common","filter":[{"StringSet":{"field":"tags","filter":["even"]}}]})).unwrap();
            let result = index.query(RecordQuery {text:r.query_string.clone(),vector:None,query_type:r.query_type(),mode:r.search_mode(std::num::NonZeroUsize::new(anyseek::server::api_types::DEFAULT_NPROBE).unwrap()).unwrap(),offset:0,length:10,result_type:r.result_type(),fields:vec![],filters:r.facet_filter,sort:vec![],temporal:None}).await.unwrap();
            assert!(labels(&result).await.is_empty());

            drop(index);
            fs::remove_dir_all(path).unwrap();
        }
    }
}
