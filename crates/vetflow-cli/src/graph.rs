//! Draws the tasks of a run and what each comes after, as an SVG.

use std::collections::{BTreeMap, HashMap};
use std::fmt::Write;

const BOX_HEIGHT: usize = 32;
const ROW: usize = 48;
/// The space between two columns, where the lines go.
const GAP: usize = 56;
/// Roughly what a letter of the page takes, and the room around a name.
const LETTER: usize = 8;
const PADDING: usize = 24;
/// Nobody can read a graph with more tasks.
const MOST_TASKS: usize = 200;

/// A task to draw. Its name and address are escaped already.
pub struct Node {
    pub task: String,
    pub name: String,
    pub address: String,
    pub state: String,
}

/// One place of a column, a task or a line that goes through to a later column.
#[derive(Clone, Copy, PartialEq)]
enum Place {
    Task(usize),
    /// The line and the column.
    Line(usize, usize),
}

/// The tasks in columns, each one in a column after those it comes after.
struct Drawing {
    columns: Vec<Vec<Place>>,
    /// Every line as the places it goes through, from task to task.
    lines: Vec<Vec<Place>>,
}

/// Each task goes in the first column where everything it comes after is on its
/// left. A line longer than one column gets a place in those between, so that it
/// does not cross any box, and the places of each column are sorted by those they
/// come from.
fn arrange(tasks: usize, after: &[(usize, usize)]) -> Drawing {
    let mut column = vec![0; tasks];
    // The longest way has as many steps as tasks at most.
    for _ in 0..tasks {
        for &(task, before) in after {
            column[task] = column[task].max(column[before] + 1);
        }
    }
    let width = column.iter().max().map_or(0, |last| last + 1);
    let mut columns = vec![Vec::new(); width];
    for (task, &column) in column.iter().enumerate() {
        columns[column].push(Place::Task(task));
    }
    let mut lines = Vec::new();
    for (line, &(task, before)) in after.iter().enumerate() {
        let mut through = vec![Place::Task(before)];
        let between = column[before] + 1..column[task];
        for (at, place) in between.map(|at| (at, Place::Line(line, at))) {
            columns[at].push(place);
            through.push(place);
        }
        through.push(Place::Task(task));
        lines.push(through);
    }
    for next in 1..width {
        let (left, right) = columns.split_at_mut(next);
        let left = &left[next - 1];
        let height = |place: Place| {
            let from = lines.iter().flat_map(|line| line.windows(2));
            let from = from.filter(|step| step[1] == place).map(|step| step[0]);
            let rows: Vec<usize> = from
                .filter_map(|from| left.iter().position(|other| *other == from))
                .collect();
            // Twice the mean, to stay in whole numbers.
            2 * rows.iter().sum::<usize>() / rows.len().max(1)
        };
        right[0].sort_by_cached_key(|place| height(*place));
    }
    Drawing { columns, lines }
}

/// The graph of `nodes`, where `after` has what each task comes after. Nothing
/// when no task comes after another, or when there are too many.
pub fn draw(nodes: &[Node], after: &BTreeMap<String, Vec<String>>) -> Option<String> {
    let index: HashMap<&str, usize> = nodes
        .iter()
        .enumerate()
        .map(|(place, node)| (node.task.as_str(), place))
        .collect();
    let mut pairs = Vec::new();
    for (task, before) in after {
        for before in before {
            if let (Some(&task), Some(&before)) =
                (index.get(task.as_str()), index.get(before.as_str()))
            {
                pairs.push((task, before));
            }
        }
    }
    if pairs.is_empty() || nodes.len() > MOST_TASKS {
        return None;
    }
    let Drawing { columns, lines } = arrange(nodes.len(), &pairs);

    let tallest = columns.iter().map(Vec::len).max()?;
    let height = tallest * ROW;
    // Where the box or the turn of the line of each place is, and how wide.
    let mut spots: Vec<(Place, usize, usize, usize)> = Vec::new();
    let mut x = 0;
    for places in &columns {
        let letters = places.iter().map(|place| match place {
            Place::Task(task) => nodes[*task].task.chars().count(),
            Place::Line(..) => 0,
        });
        let width = letters.max().unwrap_or(0) * LETTER + PADDING;
        let top = (height - places.len() * ROW) / 2;
        for (row, place) in places.iter().enumerate() {
            spots.push((*place, x, top + row * ROW + ROW / 2, width));
        }
        x += width + GAP;
    }
    let width = x - GAP;
    let spot = |place: Place| spots.iter().find(|spot| spot.0 == place);

    // One more on each side, for the border of the boxes at the edges.
    let size = format!(
        "width=\"{0}\" height=\"{1}\" viewBox=\"-1 -1 {0} {1}\"",
        width + 2,
        height + 2
    );
    let mut out = format!("<svg class=\"graph\" {size}>");
    for line in &lines {
        let mut path = String::new();
        for step in line.windows(2) {
            let (Some(&(_, x1, y1, width)), Some(&(_, x2, y2, _))) = (spot(step[0]), spot(step[1]))
            else {
                continue;
            };
            let x1 = x1 + width;
            let middle = (x1 + x2) / 2;
            let start = if path.is_empty() { 'M' } else { 'L' };
            let _ = write!(
                path,
                "{start}{x1} {y1}C{middle} {y1} {middle} {y2} {x2} {y2}"
            );
        }
        let _ = write!(out, "<path d=\"{path}\"/>");
    }
    for &(place, x, y, width) in &spots {
        let Place::Task(task) = place else { continue };
        let node = &nodes[task];
        let _ = write!(
            out,
            "<a href=\"{}\" class=\"{state}\"><title>{state}</title><rect x=\"{x}\" y=\"{}\" width=\"{width}\" height=\"{BOX_HEIGHT}\" rx=\"4\"/><text x=\"{}\" y=\"{y}\">{}</text></a>",
            node.address,
            y - BOX_HEIGHT / 2,
            x + width / 2,
            node.name,
            state = node.state,
        );
    }
    out += "</svg>";
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_task_is_right_of_what_it_comes_after() {
        // 3 comes after 0 directly and through 1 and 2.
        let drawing = arrange(4, &[(3, 2), (3, 0), (2, 1), (1, 0)]);
        let expected = [
            vec![Place::Task(0)],
            vec![Place::Task(1), Place::Line(1, 1)],
            vec![Place::Task(2), Place::Line(1, 2)],
            vec![Place::Task(3)],
        ];
        assert!(drawing.columns == expected);
        let long = [
            Place::Task(0),
            Place::Line(1, 1),
            Place::Line(1, 2),
            Place::Task(3),
        ];
        assert!(drawing.lines[1] == long);
    }

    #[test]
    fn a_column_follows_the_order_of_the_one_before() {
        // 3 comes after 0 and 2 after 1, so 3 goes above.
        let drawing = arrange(4, &[(2, 1), (3, 0)]);
        assert!(drawing.columns[1] == [Place::Task(3), Place::Task(2)]);
    }

    #[test]
    fn tasks_that_do_not_depend_on_each_other_have_no_graph() {
        let node = |task: &str| Node {
            task: task.into(),
            name: task.into(),
            address: format!("/{task}"),
            state: "done".into(),
        };
        let nodes = [node("a"), node("b")];
        assert!(draw(&nodes, &BTreeMap::new()).is_none());
        // Nor is there a line to a task that is not drawn, such as an instance.
        let after = BTreeMap::from([("b".to_owned(), vec!["a[0]".to_owned()])]);
        assert!(draw(&nodes, &after).is_none());
        let after = BTreeMap::from([("b".to_owned(), vec!["a".to_owned()])]);
        let drawn = draw(&nodes, &after).unwrap();
        assert_eq!(drawn.matches("<path ").count(), 1);
        assert_eq!(drawn.matches("<rect ").count(), 2);
    }
}
