//! Asks for each of its arguments, which are urls, and prints the status and the text of
//! each answer, or the error.

use wasip2::http::outgoing_handler::handle;
use wasip2::http::types::{ErrorCode, Fields, OutgoingRequest, Scheme};

fn main() {
    let answers = std::env::args().skip(1).map(|url| match get(&url) {
        Ok((status, body)) => format!("[{status},{body:?}]"),
        Err(err) => format!("{:?}", format!("{err:?}")),
    });
    println!("[{}]", answers.collect::<Vec<_>>().join(","));
}

fn get(url: &str) -> Result<(u16, String), ErrorCode> {
    let (scheme, rest) = url.split_once("://").unwrap();
    let (host, path) = rest.split_once('/').unwrap();
    let scheme = if scheme == "https" {
        Scheme::Https
    } else {
        Scheme::Http
    };
    let request = OutgoingRequest::new(Fields::new());
    request.set_scheme(Some(&scheme)).unwrap();
    request.set_authority(Some(host)).unwrap();
    request.set_path_with_query(Some(&format!("/{path}"))).unwrap();

    let answer = handle(request, None)?;
    answer.subscribe().block();
    let response = answer.get().unwrap().unwrap()?;
    let body = response.consume().unwrap();
    let stream = body.stream().unwrap();
    let mut text = Vec::new();
    while let Ok(read) = stream.blocking_read(1024) {
        text.extend(read);
    }
    Ok((response.status(), String::from_utf8(text).unwrap()))
}
