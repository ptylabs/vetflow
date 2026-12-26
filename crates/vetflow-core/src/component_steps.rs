//! The steps of a `wasm` task, which it makes through the interface of `wit/task.wit`.

use serde_json::Value;
use wasmtime::component::{HasSelf, Linker, Resource};

use crate::wasm::State;
use crate::{Journal, OpenStep, Step, TaskError};

use bindings::vetflow::task::steps::{self, Begun, Host, HostStep};

mod bindings {
    wasmtime::component::bindgen!({
        path: "wit",
        imports: { default: async | trappable },
        with: { "vetflow:task/steps/step": crate::OpenStep },
    });
}

pub(crate) struct Steps {
    journal: Journal,
    /// Why the attempt had to end in the middle of the component.
    pub stopped: Option<TaskError>,
}

impl Steps {
    pub fn new(journal: Journal) -> Self {
        Self {
            journal,
            stopped: None,
        }
    }

    /// Ends the component when `result` is an error, which is then the one of the attempt.
    fn or_stop<T>(&mut self, result: Result<T, TaskError>) -> wasmtime::Result<T> {
        result.map_err(|err| {
            let trap = wasmtime::Error::msg(err.to_string());
            self.stopped = Some(err);
            trap
        })
    }
}

pub(crate) fn add_to_linker(linker: &mut Linker<State>) -> wasmtime::Result<()> {
    steps::add_to_linker::<_, HasSelf<_>>(linker, |state| state)
}

impl Host for State {
    async fn begin(&mut self, name: String, request: String) -> wasmtime::Result<Begun> {
        let begun = parse(&name, &request).and_then(|req| self.steps.journal.begin(&name, req));
        Ok(match self.steps.or_stop(begun)? {
            Step::Recorded(answer) => Begun::Recorded(answer.to_string()),
            Step::New(step) => Begun::Call(self.table.push(step)?),
        })
    }
}

impl HostStep for State {
    async fn succeed(
        &mut self,
        step: Resource<OpenStep>,
        answer: String,
        usage: Option<steps::Usage>,
    ) -> wasmtime::Result<String> {
        let step = self.ended(step, usage)?;
        let stored = match parse(step.name(), &answer) {
            Ok(answer) => step.succeed(answer).await,
            Err(err) => Err(err),
        };
        Ok(self.steps.or_stop(stored)?.to_string())
    }

    async fn fail(
        &mut self,
        step: Resource<OpenStep>,
        error: String,
        usage: Option<steps::Usage>,
    ) -> wasmtime::Result<()> {
        let stored = self.ended(step, usage)?.fail(&error).await;
        self.steps.or_stop(stored)
    }

    async fn drop(&mut self, step: Resource<OpenStep>) -> wasmtime::Result<()> {
        self.table.delete(step)?;
        Ok(())
    }
}

impl State {
    /// The step that the component made a call for, with what the call used.
    fn ended(
        &mut self,
        step: Resource<OpenStep>,
        usage: Option<steps::Usage>,
    ) -> wasmtime::Result<OpenStep> {
        let step = self.table.delete(step)?;
        if let Some(usage) = usage {
            step.ctx().record_usage(crate::Usage {
                input_tokens: usage.input_tokens,
                output_tokens: usage.output_tokens,
                cost: usage.cost,
            });
        }
        Ok(step)
    }
}

fn parse(step: &str, json: &str) -> Result<Value, TaskError> {
    serde_json::from_str(json).map_err(|err| {
        TaskError::msg(format!(
            "step `{step}` got something that is not JSON: {err}"
        ))
    })
}
