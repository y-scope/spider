use spider_core::task::TaskGraph;

const TASK_GRAPH_IN_JSON: &str = r#"{
  "schema_version": "0.1.0",
  "commit_task": {
    "tdl_context": {"package": "test_pkg", "task_func": "commit_fn"},
    "execution_policy": {
      "max_num_retry": 1,
      "max_num_instances": 1,
      "timeout_policy": {"soft_timeout_ms": 150000, "hard_timeout_ms": 300000}
    }
  },
  "cleanup_task": {
    "tdl_context": {"package": "test_pkg", "task_func": "cleanup_fn"}
  },
  "tasks": [
    {
      "tdl_context": {"package": "test_pkg", "task_func": "fn_1"},
      "execution_policy": {
        "max_num_retry": 3,
        "max_num_instances": 2,
        "timeout_policy": {"soft_timeout_ms": 200000, "hard_timeout_ms": 600000}
      },
      "inputs": [
        {
          "Value": {
            "Primitive": {
              "Int": "Int32"
            }
          }
        },
        {
          "Value": {
            "Primitive": {
              "Float": "Float64"
            }
          }
        }
      ],
      "outputs": [
        {
          "Value": {
            "Primitive": {
              "Int": "Int64"
            }
          }
        },
        {
          "Value": {
            "Primitive": "Boolean"
          }
        }
      ],
      "input_sources": null
    },
    {
      "tdl_context": {"package": "test_pkg", "task_func": "fn_2"},
      "inputs": [
        {
          "Value": {
            "Bytes": {}
          }
        }
      ],
      "outputs": [
        {
          "Value": {
            "List": {
              "Primitive": {
                "Int": "Int32"
              }
            }
          }
        },
        {
          "Value": {
            "Bytes": {}
          }
        }
      ],
      "input_sources": null
    },
    {
      "tdl_context": {"package": "test_pkg", "task_func": "fn_3"},
      "inputs": [
        {
          "Value": {
            "Primitive": {
              "Int": "Int64"
            }
          }
        }
      ],
      "outputs": [
        {
          "Value": {
            "Map": {
              "key": {
                "Int": "Int32"
              },
              "value": {
                "Primitive": {
                  "Float": "Float64"
                }
              }
            }
          }
        },
        {
          "Value": {
            "Struct": "Result"
          }
        }
      ],
      "input_sources": [
        {
          "task_idx": 0,
          "position": 0
        }
      ]
    },
    {
      "tdl_context": {"package": "test_pkg", "task_func": "fn_4"},
      "inputs": [
        {
          "Value": {
            "Map": {
              "key": {
                "Int": "Int32"
              },
              "value": {
                "Primitive": {
                  "Float": "Float64"
                }
              }
            }
          }
        },
        {
          "Value": {
            "Primitive": "Boolean"
          }
        }
      ],
      "outputs": [
        {
          "Value": {
            "Primitive": {
              "Int": "Int32"
            }
          }
        }
      ],
      "input_sources": [
        {
          "task_idx": 2,
          "position": 0
        },
        {
          "task_idx": 0,
          "position": 1
        }
      ]
    },
    {
      "tdl_context": {"package": "test_pkg", "task_func": "fn_5"},
      "inputs": [
        {
          "Value": {
            "Map": {
              "key": {
                "Int": "Int32"
              },
              "value": {
                "Primitive": {
                  "Float": "Float64"
                }
              }
            }
          }
        },
        {
          "Value": {
            "List": {
              "Primitive": {
                "Int": "Int32"
              }
            }
          }
        }
      ],
      "outputs": [
        {
          "Value": {
            "Primitive": {
              "Float": "Float32"
            }
          }
        },
        {
          "Value": {
            "Bytes": {}
          }
        }
      ],
      "input_sources": [
        {
          "task_idx": 2,
          "position": 0
        },
        {
          "task_idx": 1,
          "position": 0
        }
      ]
    },
    {
      "tdl_context": {"package": "test_pkg", "task_func": "fn_6"},
      "inputs": [
        {
          "Value": {
            "Primitive": {
              "Int": "Int32"
            }
          }
        }
      ],
      "outputs": [
        {
          "Value": {
            "Primitive": "Boolean"
          }
        },
        {
          "Value": {
            "List": {
              "Bytes": {}
            }
          }
        }
      ],
      "input_sources": [
        {
          "task_idx": 3,
          "position": 0
        }
      ]
    },
    {
      "tdl_context": {"package": "test_pkg", "task_func": "fn_7"},
      "inputs": [
        {
          "Value": {
            "List": {
              "Bytes": {}
            }
          }
        },
        {
          "Value": {
            "List": {
              "Bytes": {}
            }
          }
        },
        {
          "Value": {
            "Primitive": "Boolean"
          }
        },
        {
          "Value": {
            "Bytes": {}
          }
        }
      ],
      "outputs": [
        {
          "Value": {
            "Primitive": {
              "Int": "Int64"
            }
          }
        }
      ],
      "input_sources": [
        {
          "task_idx": 5,
          "position": 1
        },
        {
          "task_idx": 5,
          "position": 1
        },
        {
          "task_idx": 5,
          "position": 0
        },
        {
          "task_idx": 4,
          "position": 1
        }
      ]
    },
    {
      "tdl_context": {"package": "test_pkg", "task_func": "fn_8"},
      "inputs": [
        {
          "Value": {
            "List": {
              "Bytes": {}
            }
          }
        }
      ],
      "outputs": [
        {
          "Value": {
            "Primitive": {
              "Float": "Float64"
            }
          }
        }
      ],
      "input_sources": [
        {
          "task_idx": 5,
          "position": 1
        }
      ]
    },
    {
      "tdl_context": {"package": "test_pkg", "task_func": "fn_9"},
      "inputs": [
        {
          "Value": {
            "Bytes": {}
          }
        },
        {
          "Value": {
            "List": {
              "Primitive": {
                "Int": "Int32"
              }
            }
          }
        }
      ],
      "outputs": [
        {
          "Value": {
            "Primitive": {
              "Int": "Int32"
            }
          }
        }
      ],
      "input_sources": [
        {
          "task_idx": 1,
          "position": 1
        },
        {
          "task_idx": 1,
          "position": 0
        }
      ]
    },
    {
      "tdl_context": {"package": "test_pkg", "task_func": "fn_10"},
      "inputs": [],
      "outputs": [],
      "input_sources": null
    }
  ]
}"#;

#[test]
fn test_serde() {
    // Test JSON serde
    let task_graph =
        TaskGraph::from_json(TASK_GRAPH_IN_JSON).expect("deserialization from JSON should succeed");
    let serialized_task_graph = task_graph
        .to_json()
        .expect("serialization to JSON should succeed");
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(TASK_GRAPH_IN_JSON)
            .expect("deserialization from JSON should succeed"),
        serde_json::from_str::<serde_json::Value>(&serialized_task_graph)
            .expect("deserialization from JSON should succeed")
    );
    let deserialized_task_graph_from_json = TaskGraph::from_json(&serialized_task_graph)
        .expect("deserialization from JSON should succeed");
    assert_eq!(task_graph, deserialized_task_graph_from_json);

    // Test MessagePack serde
    let serialized_task_graph_msgpack = deserialized_task_graph_from_json
        .to_msgpack()
        .expect("serialization to MessagePack should succeed");
    let deserialized_task_graph_from_msgpack =
        TaskGraph::from_msgpack(&serialized_task_graph_msgpack)
            .expect("deserialization from MessagePack should succeed");
    assert_eq!(task_graph, deserialized_task_graph_from_msgpack);
    assert_eq!(
        deserialized_task_graph_from_json,
        deserialized_task_graph_from_msgpack
    );

    // Test zstd-compressed JSON serde
    let compressed_task_graph_json = task_graph
        .to_zstd_compressed_json()
        .expect("serialization to zstd-compressed JSON should succeed");
    let deserialized_task_graph_from_compressed_json =
        TaskGraph::from_zstd_compressed_json(&compressed_task_graph_json)
            .expect("deserialization from zstd-compressed JSON should succeed");
    assert_eq!(task_graph, deserialized_task_graph_from_compressed_json);
}

#[test]
fn test_invalid_schema_version() {
    let invalid_versions = vec![
        serde_json::Value::String("0.0.0".to_string()),
        serde_json::Value::Bool(true),
        serde_json::Value::Null,
        serde_json::Value::Number(123.into()),
    ];
    for invalid_version in invalid_versions {
        let mut task_graph: serde_json::Value = serde_json::from_str(TASK_GRAPH_IN_JSON)
            .expect("TASK_GRAPH_IN_JSON should be valid JSON");
        task_graph["schema_version"] = serde_json::json!(invalid_version);
        assert!(TaskGraph::from_json(&task_graph.to_string()).is_err());
    }
}

#[test]
fn test_incompatible_schema_version() {
    let mut task_graph: serde_json::Value =
        serde_json::from_str(TASK_GRAPH_IN_JSON).expect("TASK_GRAPH_IN_JSON should be valid JSON");
    // The major version is large enough that we are unlikely to use
    task_graph["schema_version"] = serde_json::json!("100000.0.0");
    assert!(TaskGraph::from_json(&task_graph.to_string()).is_err());
}

#[test]
fn test_invalid_task_descriptor() {
    let mut task_graph: serde_json::Value =
        serde_json::from_str(TASK_GRAPH_IN_JSON).expect("TASK_GRAPH_IN_JSON should be valid JSON");
    // Remove the first task descriptor, which makes the task graph invalid since other tasks depend
    // on the output of the first task.
    task_graph["tasks"]
        .as_array_mut()
        .expect("tasks should be an array")
        .remove(0);
    assert!(TaskGraph::from_json(&task_graph.to_string()).is_err());
}

#[test]
fn test_missing_fields() {
    let expected_fields = vec!["schema_version", "tasks", "commit_task", "cleanup_task"];
    for field in expected_fields {
        let mut task_graph: serde_json::Value = serde_json::from_str(TASK_GRAPH_IN_JSON)
            .expect("TASK_GRAPH_IN_JSON should be valid JSON");
        task_graph
            .as_object_mut()
            .expect("task graph should be an object")
            .remove(field);
        match TaskGraph::from_json(&task_graph.to_string()) {
            Ok(_) => panic!("deserialization should fail"),
            Err(err) => assert!(err.to_string().contains("missing field")),
        }
    }
}

/// Tests that the schema version check happens before the task descriptor check.
#[test]
fn test_schema_version_check_priority() {
    const TASK_GRAPH_WITH_INCOMPATIBLE_VERSION_AND_TASKS: &str = r#"{
        "tasks": [
          {
          "company": "yscope"
          }
        ],
        "schema_version": "1000000.0.0",
        "commit_task": null,
        "cleanup_task": null
    }"#;
    match TaskGraph::from_json(TASK_GRAPH_WITH_INCOMPATIBLE_VERSION_AND_TASKS) {
        Ok(_) => panic!("deserialization should fail"),
        Err(err) => {
            assert!(
                err.to_string()
                    .contains("incompatible task graph schema version")
            );
        }
    }
}

#[test]
fn control_flow_dependencies_round_trip_in_normalized_form() -> anyhow::Result<()> {
    const TASK_GRAPH_WITH_WAIT_FOR_IN_JSON: &str = r#"{
      "schema_version": "0.1.0",
      "commit_task": null,
      "cleanup_task": null,
      "tasks": [
        {
          "tdl_context": {"package": "test_pkg", "task_func": "fn_1"},
          "inputs": [],
          "outputs": [{"Value": {"Primitive": {"Int": "Int32"}}}],
          "input_sources": null
        },
        {
          "tdl_context": {"package": "test_pkg", "task_func": "fn_2"},
          "inputs": [],
          "outputs": [],
          "input_sources": null
        },
        {
          "tdl_context": {"package": "test_pkg", "task_func": "fn_3"},
          "inputs": [{"Value": {"Primitive": {"Int": "Int32"}}}],
          "outputs": [],
          "input_sources": [{"task_idx": 0, "position": 0}],
          "wait_for": [1, 0, 1]
        },
        {
          "tdl_context": {"package": "test_pkg", "task_func": "fn_4"},
          "inputs": [{"Value": {"Bytes": {}}}],
          "outputs": [],
          "input_sources": null,
          "wait_for": [2, 2]
        },
        {
          "tdl_context": {"package": "test_pkg", "task_func": "fn_5"},
          "inputs": [],
          "outputs": [
            {"Value": {"Primitive": {"Int": "Int32"}}},
            {"Value": {"Primitive": {"Int": "Int32"}}}
          ],
          "input_sources": null
        },
        {
          "tdl_context": {"package": "test_pkg", "task_func": "fn_6"},
          "inputs": [
            {"Value": {"Primitive": {"Int": "Int32"}}},
            {"Value": {"Primitive": {"Int": "Int32"}}},
            {"Value": {"Primitive": {"Int": "Int32"}}}
          ],
          "outputs": [],
          "input_sources": [
            {"task_idx": 4, "position": 1},
            {"task_idx": 0, "position": 0},
            {"task_idx": 4, "position": 0}
          ],
          "wait_for": [3, 0]
        }
      ]
    }"#;

    let task_graph = TaskGraph::from_json(TASK_GRAPH_WITH_WAIT_FOR_IN_JSON)?;
    let serialized_task_graph = task_graph.to_json()?;

    let mut expected_serialized_task_graph: serde_json::Value =
        serde_json::from_str(TASK_GRAPH_WITH_WAIT_FOR_IN_JSON)?;
    expected_serialized_task_graph["tasks"][2]["wait_for"] = serde_json::json!([1]);
    expected_serialized_task_graph["tasks"][3]["wait_for"] = serde_json::json!([2]);
    expected_serialized_task_graph["tasks"][5]["wait_for"] = serde_json::json!([3]);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&serialized_task_graph)?,
        expected_serialized_task_graph
    );

    let deserialized_task_graph_from_json = TaskGraph::from_json(&serialized_task_graph)?;
    assert_eq!(task_graph, deserialized_task_graph_from_json);
    Ok(())
}
