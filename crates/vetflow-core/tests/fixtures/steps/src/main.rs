//! Makes a step for each of its arguments. The call of one that begins with `bad` fails on
//! the first attempt, which ends the component, and `text` answers something that is not
//! JSON. It prints the answers.

use std::io::Read as _;

use vetflow::task::steps::{Begun, Step, Usage, begin};

wit_bindgen::generate!({ path: "../../../wit", world: "task" });

fn main() {
    let mut input = String::new();
    std::io::stdin().read_to_string(&mut input).unwrap();
    let first_attempt = input.contains(r#""attempt":1,"#);
    let mut answers = Vec::new();
    for name in std::env::args().skip(1) {
        let step = match begin(&name, r#"{"model":"small"}"#) {
            Begun::Recorded(answer) => {
                answers.push(answer);
                continue;
            }
            Begun::Call(step) => step,
        };
        eprintln!("calling {name}");
        let usage = Some(Usage {
            input_tokens: 10,
            output_tokens: 5,
            cost: Some(0.5),
        });
        if name.starts_with("bad") && first_attempt {
            Step::fail(step, "the service is down", usage);
            std::process::exit(1);
        }
        let answer = match name.as_str() {
            "text" => "not json".to_string(),
            name => format!(r#""{name} hunter2-hunter2""#),
        };
        answers.push(Step::succeed(step, &answer, usage));
    }
    println!("[{}]", answers.join(","));
}
