//! A preview shows the calls of a flow before they are made, and makes them one look
//! at a time.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::time::Duration;

use serde_json::{Value, json};
use vetflow_core::{
    Budget, CancellationToken, Control, Daemon, Engine, Flow, Map, OnReject, Preview, RunFilter,
    RunState, Store, Task, TaskError, TaskState, Usage, Verdict,
};

use common::TempStore;

#[derive(Clone, Default)]
struct Service(Arc<AtomicUsize>);

impl Service {
    fn calls(&self) -> usize {
        self.0.load(SeqCst)
    }

    async fn ask(self, request: String) -> Result<String, TaskError> {
        self.0.fetch_add(1, SeqCst);
        Ok(format!("answer to {request}"))
    }
}

/// `read` makes no call, `plan` makes two, the second with the answer of the first, and
/// `end` comes after it.
fn flow(service: &Service) -> Flow {
    let service = service.clone();
    Flow::new("trip")
        .task(Task::new("read", |_| async { Ok(json!("Lugo")) }))
        .task(
            Task::new("plan", move |ctx| {
                let service = service.clone();
                async move {
                    let city: String = ctx.input("read")?;
                    let (one, two) = (service.clone(), service);
                    let plan: String = ctx
                        .step("plan", city, |city, step| async move {
                            step.record_usage(Usage::tokens(10, 5));
                            one.ask(city).await
                        })
                        .await?;
                    let hotel: String = ctx.step("hotel", plan, |plan, _| two.ask(plan)).await?;
                    Ok(json!(hotel))
                }
            })
            .after(["read"])
            .budget(Budget::new().tokens(100)),
        )
        .task(Task::new("end", |_| async { Ok(json!(1)) }).after(["plan"]))
}

fn shown(preview: &Preview) -> Vec<(&str, &str, Value)> {
    let calls = preview.calls.iter();
    calls
        .map(|call| (call.task.as_str(), call.step.as_str(), call.request.clone()))
        .collect()
}

#[tokio::test]
async fn goes_on_one_call_at_a_time() {
    let store = TempStore::new();
    let engine = Engine::new(&store.0);
    let service = Service::default();
    let flow = flow(&service);

    let first = engine.preview(&flow, json!({})).await.unwrap();
    assert_eq!(shown(&first), [("plan", "plan", json!("Lugo"))]);
    assert_eq!(service.calls(), 0, "a preview makes no call");
    assert_eq!(first.report.state, RunState::Paused);
    assert_eq!(first.report.tasks["read"], TaskState::Done);
    assert_eq!(first.report.tasks["end"], TaskState::Pending);
    assert!(first.made.is_empty());
    let call = &first.calls[0];
    assert!(call.returns.as_deref().unwrap().ends_with("String"));
    assert_eq!(call.budgets.len(), 1);
    assert_eq!(call.budgets[0].limits.max_tokens(), Some(100));
    assert_eq!(call.budgets[0].used.tokens, 0);

    let run = first.report.run_id.as_str();
    let second = engine.preview_on(&flow, run, &first.calls).await.unwrap();
    assert_eq!(shown(&second), [("plan", "hotel", json!("answer to Lugo"))]);
    assert_eq!(service.calls(), 1);
    assert_eq!(second.made.len(), 1);
    assert_eq!(second.made[0].answer, Ok(json!("answer to Lugo")));
    assert_eq!(second.made[0].usage, Some(Usage::tokens(10, 5)));
    assert_eq!(second.calls[0].budgets[0].used.tokens, 15);

    let last = engine.preview_on(&flow, run, &second.calls).await.unwrap();
    assert_eq!(service.calls(), 2, "the first answer came from the store");
    assert_eq!(last.report.state, RunState::Succeeded);
    assert_eq!(
        last.report.outputs["plan"],
        json!("answer to answer to Lugo")
    );
    assert!(last.calls.is_empty());
}

#[tokio::test]
async fn a_call_that_is_no_longer_the_same_is_shown_again() {
    let store = TempStore::new();
    let engine = Engine::new(&store.0);
    let service = Service::default();
    let with_city = |city: &'static str| {
        let service = service.clone();
        Flow::new("trip").task(Task::new("plan", move |ctx| {
            let service = service.clone();
            async move {
                let plan: String = ctx.step("plan", city, |c, _| service.ask(c.into())).await?;
                Ok(json!(plan))
            }
        }))
    };
    let first = engine.preview(&with_city("Lugo"), json!({})).await.unwrap();
    let run = &first.report.run_id;
    let changed = with_city("Vigo");
    let second = engine.preview_on(&changed, run, &first.calls).await;
    let second = second.unwrap();
    assert_eq!(shown(&second), [("plan", "plan", json!("Vigo"))]);
    assert_eq!(service.calls(), 0);
}

#[tokio::test]
async fn a_body_that_hides_the_stop_is_stopped_all_the_same() {
    let store = TempStore::new();
    let engine = Engine::new(&store.0);
    let flow = Flow::new("hides").task(Task::new("plan", |ctx| async move {
        let answer: Result<String, _> = ctx
            .step("plan", (), |(), _| async { panic!("it was called") })
            .await;
        Ok(json!(answer.unwrap_or_else(|_| "nothing".into())))
    }));
    let preview = engine.preview(&flow, json!({})).await.unwrap();
    assert_eq!(shown(&preview), [("plan", "plan", Value::Null)]);
    assert_eq!(preview.report.tasks["plan"], TaskState::Pending);
}

#[tokio::test]
async fn the_calls_of_a_verifier_are_shown_and_a_rejection_shows_them_again() {
    let store = TempStore::new();
    let engine = Engine::new(&store.0);
    let (asked, judged) = (Service::default(), Service::default());
    let (ask, judge) = (asked.clone(), judged.clone());
    let task = Task::new("draft", move |ctx| {
        let ask = ask.clone();
        async move {
            let text: String = ctx.step("write", "text", |r, _| ask.ask(r.into())).await?;
            Ok(json!(text))
        }
    })
    .verify("judge", move |check| {
        let judge = judge.clone();
        async move {
            let first = judge.calls() == 0;
            let _: String = check
                .step("ask", "good?", |r, _| judge.ask(r.into()))
                .await?;
            Ok(match first {
                true => Verdict::Reject("no".into()),
                false => Verdict::Pass,
            })
        }
    })
    .on_reject(OnReject::Retry(1));
    let flow = Flow::new("judged").task(task);

    let mut preview = engine.preview(&flow, json!({})).await.unwrap();
    let mut steps = Vec::new();
    while let Some(call) = preview.calls.first() {
        assert_eq!(preview.calls.len(), 1);
        steps.push(call.step.clone());
        let run = preview.report.run_id.clone();
        preview = engine
            .preview_on(&flow, &run, &preview.calls)
            .await
            .unwrap();
        assert_eq!(asked.calls() + judged.calls(), steps.len());
    }
    assert_eq!(steps, ["write", "judge/ask", "write", "judge/ask"]);
    assert_eq!(preview.report.tasks["draft"], TaskState::Verified);
}

/// Several calls at once, in one body and in the instances of a mapped task. Going on
/// with some of them leaves the others.
#[tokio::test]
async fn shows_every_call_it_can_reach_and_makes_the_chosen_ones() {
    let store = TempStore::new();
    let engine = Engine::new(&store.0);
    let service = Service::default();
    let asks = service.clone();
    let flow = Flow::new("many")
        .task(Task::new("cities", |_| async {
            Ok(json!(["Lugo", "Vigo"]))
        }))
        .task(
            Task::new("plan", move |ctx| {
                let (one, two) = (asks.clone(), asks.clone());
                async move {
                    let city: String = ctx.input("city")?;
                    let (a, b) = tokio::join!(
                        ctx.step("day", &city, |c, _| one.ask(c.clone())),
                        ctx.step("night", &city, |c, _| two.ask(c.clone())),
                    );
                    let (a, b): (String, String) = (a?, b?);
                    Ok(json!([a, b]))
                }
            })
            .map(Map::over("cities", "city")),
        );
    let first = engine.preview(&flow, json!({})).await.unwrap();
    assert_eq!(first.calls.len(), 4);
    let run = first.report.run_id.as_str();
    let second = engine.preview_on(&flow, run, &first.calls[..1]).await;
    let second = second.unwrap();
    assert_eq!((service.calls(), second.calls.len()), (1, 3));
    let report = engine.preview_rest(&flow, run).await.unwrap();
    assert_eq!(report.state, RunState::Succeeded);
    assert_eq!(service.calls(), 4, "the one that was made is not repeated");
}

/// The body ends as soon as one of its calls is stopped, and the other is still there.
#[tokio::test]
async fn a_stopped_call_waits_for_the_answer_of_another() {
    let store = TempStore::new();
    let engine = Engine::new(&store.0);
    let service = Service::default();
    let asks = service.clone();
    let flow = Flow::new("both").task(Task::new("plan", move |ctx| {
        let (one, two) = (asks.clone(), asks.clone());
        async move {
            let slow = |request: &'static str, _| async move {
                tokio::time::sleep(Duration::from_millis(100)).await;
                two.ask(request.into()).await
            };
            let (a, b): (String, String) = tokio::try_join!(
                ctx.step("fast", "a", |r, _| one.ask(r.into())),
                ctx.step("slow", "b", slow),
            )?;
            Ok(json!([a, b]))
        }
    }));
    let first = engine.preview(&flow, json!({})).await.unwrap();
    assert_eq!(first.calls.len(), 2);
    let run = first.report.run_id.as_str();
    let second = engine.preview_on(&flow, run, &first.calls[1..]).await;
    let second = second.unwrap();
    assert_eq!(second.made.len(), 1);
    assert_eq!(shown(&second), [("plan", "fast", json!("a"))]);
    assert_eq!(service.calls(), 1);
}

#[tokio::test]
async fn a_call_that_fails_is_shown_again() {
    let store = TempStore::new();
    let engine = Engine::new(&store.0);
    let task = Task::new("plan", |ctx| async move {
        let answer: String = ctx
            .step("plan", "x", |_, _| async { Err(TaskError::msg("busy")) })
            .await?;
        Ok(json!(answer))
    });
    let flow = Flow::new("fails").task(task.retries(1).retry_delay(Duration::from_millis(1)));
    let first = engine.preview(&flow, json!({})).await.unwrap();
    let run = first.report.run_id.as_str();
    let second = engine.preview_on(&flow, run, &first.calls).await.unwrap();
    assert_eq!(second.made[0].answer, Err("busy".into()));
    assert_eq!(second.calls, first.calls);
    let last = engine.preview_on(&flow, run, &second.calls).await.unwrap();
    assert_eq!(last.report.state, RunState::Failed);
}

/// `text` waits for ana to approve it, and then `plan` sends it.
fn approved(service: &Service) -> Flow {
    let asks = service.clone();
    Flow::new("asks")
        .task(Task::new("text", |_| async { Ok(json!("x")) }).approve("ana"))
        .task(
            Task::new("plan", move |ctx| {
                let asks = asks.clone();
                async move {
                    let text: String = ctx.input("text")?;
                    let plan: String = ctx.step("plan", text, |t, _| asks.ask(t)).await?;
                    Ok(json!(plan))
                }
            })
            .after(["text"]),
        )
}

fn approve(store: &mut Store, run_id: &str) {
    let yes = Control::Approve;
    store
        .request(run_id, yes, Some("text"), "ana", None)
        .unwrap();
}

/// From then on it is paused too, so that no daemon makes the call that was shown.
#[tokio::test]
async fn goes_on_with_a_run_that_was_not_a_preview() {
    let store_file = TempStore::new();
    let path = &store_file.0;
    let engine = Engine::new(path);
    let service = Service::default();
    let flow = approved(&service);
    let run = engine.run(&flow, json!({})).await.unwrap();
    assert_eq!(run.state, RunState::Waiting);
    let mut store = Store::open(path).unwrap();
    approve(&mut store, &run.run_id);

    let preview = engine.preview_on(&flow, &run.run_id, &[]).await.unwrap();
    assert_eq!(shown(&preview), [("plan", "plan", json!("x"))]);
    assert_eq!(service.calls(), 0);
    let state = store.run_state(&run.run_id).unwrap();
    assert_eq!(state, Some(RunState::Paused));
}

/// The same with one whose process died halfway.
#[tokio::test]
async fn goes_on_with_a_run_that_was_interrupted() {
    let store_file = TempStore::new();
    let path = &store_file.0;
    let engine = Engine::new(path);
    let flow = Flow::new("slow").task(Task::new("plan", |ctx| async move {
        let ask = |(), _| std::future::pending::<Result<String, TaskError>>();
        Ok(json!(ctx.step("plan", (), ask).await?))
    }));
    let run = engine.run(&flow, json!({}));
    let died = tokio::time::timeout(Duration::from_millis(300), run).await;
    assert!(died.is_err());
    let store = Store::open(path).unwrap();
    let runs = store.runs(10, RunFilter::default()).unwrap();
    assert_eq!(runs[0].state, Some(RunState::Running));

    let run_id = &runs[0].id;
    let preview = engine.preview_on(&flow, run_id, &[]).await.unwrap();
    assert_eq!(shown(&preview), [("plan", "plan", Value::Null)]);
    assert_eq!(store.run_state(run_id).unwrap(), Some(RunState::Paused));
}

/// The daemon that has the flow leaves the run of a preview alone, and one that waits
/// for a person too, since it would make the calls that come after.
#[tokio::test]
async fn a_daemon_does_not_go_on_with_a_preview() {
    let store_file = TempStore::new();
    let path = &store_file.0;
    let engine = Engine::new(path);
    let service = Service::default();
    let flow = approved(&service);
    let preview = engine.preview(&flow, json!({})).await.unwrap();
    assert!(preview.calls.is_empty());
    assert_eq!(preview.report.state, RunState::Paused);
    assert_eq!(preview.report.asked["text"].as_deref(), Some("ana"));

    let daemon = Daemon::new(Engine::new(path)).flow(approved(&service), []);
    let stop = CancellationToken::new();
    let stops = async {
        tokio::time::sleep(Duration::from_millis(700)).await;
        stop.cancel();
    };
    let (ended, ()) = tokio::join!(daemon.run(stop.clone()), stops);
    ended.unwrap();
    let run_id = preview.report.run_id.as_str();
    let mut store = Store::open(path).unwrap();
    assert_eq!(store.run_state(run_id).unwrap(), Some(RunState::Paused));
    assert_eq!(service.calls(), 0);

    approve(&mut store, run_id);
    let preview = engine.preview_on(&flow, run_id, &[]).await.unwrap();
    assert_eq!(shown(&preview), [("plan", "plan", json!("x"))]);
}
