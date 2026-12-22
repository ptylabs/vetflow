//! Flows whose tasks declare what they return and read, refused before they
//! run when the two cannot match.

use serde_json::{Value, json};
use vetflow_core::{Flow, Map, RunIf, Spawned, Task};

fn task(name: &str) -> Task {
    Task::new(name, |_| async { Ok(Value::Null) })
}

fn int() -> Value {
    json!({ "type": "integer" })
}

fn list(items: Value) -> Value {
    json!({ "type": "array", "items": items })
}

/// Why the flow is refused, or an empty text when it is not.
fn refused(tasks: impl IntoIterator<Item = Task>) -> String {
    let flow = tasks.into_iter().fold(Flow::new("f"), Flow::task);
    flow.check()
        .map_or_else(|err| err.to_string(), |()| String::new())
}

fn numbers() -> Task {
    task("numbers").returns(list(int()))
}

#[test]
fn a_task_that_reads_something_else_is_refused() {
    let sum = || task("sum").after(["numbers"]);
    let text = json!({ "type": "string" });
    assert_eq!(
        refused([numbers(), sum().reads("numbers", list(int()))]),
        ""
    );
    let why = refused([numbers(), sum().reads("numbers", text.clone())]);
    let expected =
        "task `sum` cannot read what `numbers` gives it, which is a list where it needs a string";
    assert!(why.ends_with(expected), "{why}");
    // A task that declares nothing is not checked.
    assert_eq!(refused([task("numbers"), sum().reads("numbers", text)]), "");
    assert_eq!(refused([numbers(), sum()]), "");
    let why = refused([numbers(), sum().reads("letters", int())]);
    assert!(
        why.contains("reads `letters`, which it does not run after"),
        "{why}"
    );
}

#[test]
fn an_input_that_may_be_missing_has_to_allow_null() {
    let ints = || list(int());
    let maybe = || json!({ "anyOf": [ints(), { "type": "null" }] });
    let sum = |schema: Value| task("sum").reads("numbers", schema);
    let of = |sum: Task| refused([numbers(), sum]);
    let null = "is null where it needs a list";
    let any = |schema| of(sum(schema).after_any(["numbers"]));
    assert!(any(ints()).ends_with(null));
    assert_eq!(any(maybe()), "");
    let done = |schema| of(sum(schema).after(["numbers"]).run_if(RunIf::AllDone));
    assert!(done(ints()).ends_with(null));
    assert_eq!(done(maybe()), "");
    // It is needed on its own as well, so it is never missing.
    let both = sum(ints()).after(["numbers"]).after_any(["numbers"]);
    assert_eq!(of(both), "");
}

#[test]
fn a_mapped_task_reads_an_element_and_gives_a_list() {
    let text = || json!({ "type": "string" });
    let half = |element: Value| {
        task("half")
            .map(Map::over("numbers", "n"))
            .reads("n", element)
            .returns(text())
    };
    let show = |schema: Value| task("show").after(["half"]).reads("half", schema);
    assert_eq!(refused([numbers(), half(int()), show(list(text()))]), "");
    let why = refused([numbers(), half(text())]);
    assert!(
        why.ends_with("at `[]` is an integer where it needs a string"),
        "{why}"
    );
    let why = refused([numbers(), half(int()), show(text())]);
    assert!(why.ends_with("is a list where it needs a string"), "{why}");
    let one = task("numbers").returns(int());
    let why = refused([one, half(int())]);
    assert!(
        why.ends_with("is an integer where it needs a list"),
        "{why}"
    );
}

#[test]
fn a_spawned_task_gives_a_list_too() {
    let step = || {
        let step = task("step").spawned(Spawned::by(["numbers"], "n"));
        step.reads("n", json!({ "type": "string" })).returns(int())
    };
    let show = |schema: Value| task("show").after(["step"]).reads("step", schema);
    assert_eq!(refused([numbers(), step(), show(list(int()))]), "");
    let why = refused([numbers(), step(), show(int())]);
    assert!(
        why.ends_with("is a list where it needs an integer"),
        "{why}"
    );
}

#[cfg(feature = "schema")]
#[test]
fn the_schema_an_output_is_checked_against_is_what_it_returns() {
    let numbers = task("numbers").schema(&list(int())).unwrap();
    let why = refused([
        numbers,
        task("sum").after(["numbers"]).reads("numbers", int()),
    ]);
    assert!(
        why.ends_with("is a list where it needs an integer"),
        "{why}"
    );
}
