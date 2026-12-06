//! Loss patterns for the exhaustive codec tests.

/// Every `size`-element subset of `0..n`, ascending.
pub fn combinations(n: usize, size: usize) -> Vec<Vec<usize>> {
    let mut out = Vec::new();
    let mut current = Vec::new();
    let mut stack = vec![0usize];
    while let Some(next) = stack.pop() {
        if current.len() == size {
            out.push(current.clone());
            current.pop();
            continue;
        }
        if next >= n {
            current.pop();
            continue;
        }
        stack.push(next + 1);
        current.push(next);
        stack.push(next + 1);
    }
    out
}
