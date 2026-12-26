//! Counts the words of an article. An ordinary program, built as a component.

use std::io::Read;

fn main() {
    let mut given = String::new();
    std::io::stdin().read_to_string(&mut given).unwrap();
    // The article is the only text of the input. A real one would use serde_json.
    let article = given.split(r#""article":""#).nth(1).unwrap();
    let article = article.split('"').next().unwrap();
    eprintln!("read {} letters", article.chars().count());
    println!("{}", article.split_whitespace().count());
}
