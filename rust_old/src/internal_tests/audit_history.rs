use crate::core::{
    context::{
        compaction::{select_range, summary_payload, valid_summary},
        history::read_payload,
    },
    storage::journal::Records,
};
use serde_json::{Value, json};

fn records() -> (Records, &'static str) {
    let id = "history";
    let mut records = Records::new();
    records.insert(
        "init".into(),
        json!({"owner":{"id":"owner"},"kind":"interactive"}),
    );
    records.insert("conversation:main".into(), json!({"id":id,"key":"main"}));
    for (index, message) in [
        json!({"role":"user","content":"first","turnId":"turn-1","messageId":"msg-1"}),
        json!({"role":"assistant","content":"done","messageId":"msg-2"}),
        json!({"role":"user","content":"active","turnId":"turn-2","messageId":"msg-3"}),
    ]
    .into_iter()
    .enumerate()
    {
        records.insert(format!("message:{id}:{index}"), message);
    }
    records.insert(
        "input:one".into(),
        json!({"turnId":"turn-1","requestId":"req-1","submissionId":"sub-1","content":"first"}),
    );
    (records, id)
}

#[test]
fn compaction_projection_keeps_frozen_history_and_source_input() {
    let (mut records, id) = records();
    records.insert("request:sum-1".into(), json!({"result":{"text":"summary"}}));
    records.insert(
        "compaction:compact-1".into(),
        json!({"historyId":id,"from":0,"to":2,"summary":"sum-1","replacement":"request:new"}),
    );
    let frozen = read_payload(&records, &json!({"history":{"id":id,"count":3}})).unwrap();
    let mut init = records["init"].clone();
    init["kind"] = json!("workflow");
    records.insert("init".into(), init);
    let projected = read_payload(
        &records,
        &json!({"history":{"id":id,"count":3,"compaction":"compact-1"}}),
    )
    .unwrap();
    let contents: Vec<_> = frozen["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["content"].as_str().unwrap())
        .collect();
    assert_eq!(contents, ["first", "done", "active"]);
    assert!(
        projected["messages"][0]["content"]
            .as_str()
            .unwrap()
            .contains("Historical summary")
    );
    assert!(
        projected["messages"][0]["content"]
            .as_str()
            .unwrap()
            .contains("Initial task source: internal workflow investigation")
    );
    assert!(
        projected["messages"][1]["content"]
            .as_str()
            .unwrap()
            .contains("Historical accepted input")
    );
    assert!(
        projected["messages"][1]["content"]
            .as_str()
            .unwrap()
            .contains("req-1")
    );
    assert_eq!(projected["messages"][2]["content"], "active");
}

#[test]
fn summary_references_are_limited_to_selected_prefix() {
    let (records, id) = records();
    let payload = json!({"model":"m","maxOutputTokens":10,"history":{"id":id,"count":3}});
    let source = summary_payload(&records, &payload, &json!({"from":0,"to":2})).unwrap();
    let content = source["messages"][1]["content"].as_str().unwrap();
    let material: Value = serde_json::from_str(content.split_once('\n').unwrap().1).unwrap();
    let refs: Vec<_> = material["references"]
        .as_array()
        .unwrap()
        .iter()
        .map(Value::as_str)
        .flatten()
        .collect();
    for id in [
        "history",
        "message:history:0",
        "message:history:1",
        "turn-1",
        "msg-1",
        "msg-2",
        "req-1",
        "sub-1",
    ] {
        assert!(refs.contains(&id), "missing source reference {id}");
    }
    assert!(!refs.contains(&"message:history:2"));
    let valid = "任务与约束\na\n事实与证据\nb\n已完成动作\nc\n未决问题\nd\n当时的工作位置\ne";
    assert!(valid_summary(&json!({"stop":"stop","text":valid}), &source));
    let spaced_colon = valid.replace("任务与约束", "任务与约束 :");
    assert!(valid_summary(
        &json!({"stop":"stop","text":spaced_colon}),
        &source
    ));
    let invalid_heading = valid.replace("任务与约束", "#######任务与约束");
    assert!(!valid_summary(
        &json!({"stop":"stop","text":invalid_heading}),
        &source
    ));
    let leading_space = valid.replace("任务与约束", "  任务与约束");
    assert!(!valid_summary(
        &json!({"stop":"stop","text":leading_space}),
        &source
    ));
    let multiple_colons = valid.replace("任务与约束", "任务与约束::");
    assert!(!valid_summary(
        &json!({"stop":"stop","text":multiple_colons}),
        &source
    ));
    let summary = "任务与约束\na\n事实与证据\nb\n已完成动作\nc\n未决问题\nd\n当时的工作位置\ne [ref:message:history:2]";
    assert!(!valid_summary(
        &json!({"stop":"stop","text":summary}),
        &source
    ));
}

#[test]
fn summary_refs_exclude_same_turn_calls_after_range_end() {
    let history_id = "history";
    let turn_id = "same-turn";
    let messages = [
        json!({"role":"user","content":"query","turnId":turn_id,"messageId":"user-message"}),
        json!({"role":"assistant","content":"","turnId":turn_id,"toolCalls":[{"id":"provider-1"}]}),
        json!({"role":"tool","content":"first evidence","turnId":turn_id,"callId":"provider-1"}),
        json!({"role":"assistant","content":"","turnId":turn_id,"toolCalls":[{"id":"provider-2"}]}),
        json!({"role":"tool","content":"later evidence","turnId":turn_id,"callId":"provider-2"}),
    ];
    let mut records = Records::new();
    records.insert(
        "init".into(),
        json!({"owner":{"id":"owner"},"kind":"interactive"}),
    );
    records.insert(
        "conversation:main".into(),
        json!({"id":history_id,"key":"main"}),
    );
    records.insert(
        "input:one".into(),
        json!({"turnId":turn_id,"requestId":"req","submissionId":"sub","content":"query"}),
    );
    records.insert("call:one".into(), json!({"callRef":"call-ref-1","conversationKey":"main","turnId":turn_id,"providerCallId":"provider-1","evidence":{"artifact":{"ref":"artifact-in-range"}}}));
    records.insert("call:two".into(), json!({"callRef":"call-ref-2","conversationKey":"main","turnId":turn_id,"providerCallId":"provider-2","evidence":{"artifact":{"ref":"artifact-after-range"}}}));
    for (index, message) in messages.into_iter().enumerate() {
        records.insert(format!("message:{history_id}:{index}"), message);
    }
    let payload = json!({"model":"m","maxOutputTokens":10,"history":{"id":history_id,"count":5}});
    let source = summary_payload(&records, &payload, &json!({"from":1,"to":3})).unwrap();
    let content = source["messages"][1]["content"].as_str().unwrap();
    let material: Value = serde_json::from_str(content.split_once('\n').unwrap().1).unwrap();
    let refs: Vec<_> = material["references"]
        .as_array()
        .unwrap()
        .iter()
        .map(Value::as_str)
        .flatten()
        .collect();
    for id in ["call-ref-1", "artifact-in-range", "provider-1"] {
        assert!(refs.contains(&id));
    }
    assert!(!refs.contains(&"call-ref-2"));
    assert!(!refs.contains(&"artifact-after-range"));
    let summary = "任务与约束\na\n事实与证据\nb [ref:artifact-after-range]\n已完成动作\nc\n未决问题\nd\n当时的工作位置\ne";
    assert!(!valid_summary(
        &json!({"stop":"stop","text":summary}),
        &source
    ));
}

#[test]
fn summary_source_uses_history_offset_when_older_notes_exist() {
    let (records, id) = records();
    let payload = json!({"model":"m","maxOutputTokens":10,"history":{"id":id,"count":3,"notes":[{"before":0,"content":"old note"}]}});
    let source = summary_payload(&records, &payload, &json!({"from":2,"to":3})).unwrap();
    let content = source["messages"][1]["content"].as_str().unwrap();
    let material: Value = serde_json::from_str(content.split_once('\n').unwrap().1).unwrap();
    assert_eq!(material["messages"][0]["content"], "active");
    assert_eq!(material["messages"].as_array().unwrap().len(), 1);
}

#[test]
fn range_rejects_unclosed_and_unpaired_tool_batches() {
    for tool_message in [
        json!({"role":"assistant","content":"calling","toolCalls":[{"id":"call-1"}]}),
        json!({"role":"tool","callId":"unknown","content":"orphan"}),
    ] {
        let (mut records, id) = records();
        let payload = json!({"history":{"id":id,"count":3},"model":"m","maxOutputTokens":10});
        let closed = records.clone();
        let frozen = read_payload(&closed, &payload).unwrap();
        records.insert(format!("message:{id}:1"), tool_message);
        let error = select_range(&records, &payload, 1, "turn-2", 0).unwrap_err();
        assert!(error.code == "unclosed-tool-batch" || error.code == "corrupt-session");
        assert!(select_range(&closed, &payload, 1, "turn-2", 0).is_ok());
        assert_eq!(read_payload(&closed, &payload).unwrap(), frozen);
    }
}

#[test]
fn projection_rejects_out_of_bounds_compaction() {
    let (mut records, id) = records();
    records.insert(
        "compaction:bad".into(),
        json!({"historyId":id,"from":0,"to":4,"summary":"missing","replacement":"r"}),
    );
    let result = read_payload(
        &records,
        &json!({"history":{"id":id,"count":3,"compaction":"bad"}}),
    );
    assert_eq!(result.unwrap_err().code, "corrupt-session");
}

#[test]
fn compaction_notes_belong_to_original_half_open_range_and_do_not_replay_after_adoption() {
    let mut records = Records::new();
    records.insert(
        "init".into(),
        json!({"kind":"interactive","owner":{"id":"owner"}}),
    );
    records.insert(
        "conversation:main".into(),
        json!({"key":"main","id":"notes","messageCount":8}),
    );
    for i in 0..8 {
        records.insert(
            format!("message:notes:{i}"),
            json!({"role":"assistant","content":format!("m{i}")}),
        );
    }
    let notes = json!([{"before":1,"content":"note1"},{"before":2,"content":"note2"},{"before":4,"content":"note4"},{"before":8,"content":"note8"}]);
    let payload = json!({"model":"m","history":{"id":"notes","count":8,"notes":notes}});
    let source = summary_payload(&records, &payload, &json!({"from":1,"to":4})).unwrap();
    let text = source["messages"][1]["content"].as_str().unwrap();
    assert!(text.contains("note1"));
    assert!(text.contains("note2"));
    assert!(!text.contains("note4"));
    assert!(!text.contains("note8"));
    records.insert(
        "request:summary1".into(),
        json!({"result":{"text":"summary1"}}),
    );
    records.insert(
        "compaction:one".into(),
        json!({"historyId":"notes","from":1,"to":4,"summary":"summary1","replacement":"new"}),
    );
    let mut adopted = payload.clone();
    adopted["history"]["compaction"] = json!("one");
    let rendered = read_payload(&records, &adopted).unwrap();
    let messages = rendered["messages"].as_array().unwrap();
    let text = messages
        .iter()
        .filter_map(|m| m["content"].as_str())
        .collect::<Vec<_>>();
    assert!(!text.contains(&"note1"));
    assert!(!text.contains(&"note2"));
    assert_eq!(text.iter().filter(|v| **v == "note4").count(), 1);
    assert_eq!(text.iter().filter(|v| **v == "note8").count(), 1);
    assert!(
        text.iter().position(|v| *v == "note4").unwrap()
            < text.iter().position(|v| *v == "m4").unwrap()
    );
    let second = summary_payload(&records, &adopted, &json!({"from":1,"to":6})).unwrap();
    let second = second["messages"][1]["content"].as_str().unwrap();
    assert!(second.contains("summary1"));
    assert!(second.contains("note4"));
    assert!(!second.contains("note1"));
    assert!(!second.contains("note2"));
    assert!(!second.contains("note8"));
}
