//! Small dense matrices over GF(2^8): the decoding systems of a stripe, at most its parity count
//! square.

use crate::gf256;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Matrix {
    rows: usize,
    cols: usize,
    cells: Vec<u8>,
}

impl Matrix {
    pub(crate) fn from_fn(rows: usize, cols: usize, entry: impl Fn(usize, usize) -> u8) -> Self {
        let mut cells = Vec::new();
        for row in 0..rows {
            for col in 0..cols {
                cells.push(entry(row, col));
            }
        }
        Self { rows, cols, cells }
    }

    fn index(&self, row: usize, col: usize) -> Option<usize> {
        if row < self.rows && col < self.cols {
            row.checked_mul(self.cols)?.checked_add(col)
        } else {
            None
        }
    }

    pub(crate) fn get(&self, row: usize, col: usize) -> u8 {
        self.index(row, col)
            .and_then(|at| self.cells.get(at))
            .copied()
            .unwrap_or(0)
    }

    fn set(&mut self, row: usize, col: usize, value: u8) -> Option<()> {
        let at = self.index(row, col)?;
        *self.cells.get_mut(at)? = value;
        Some(())
    }

    /// The inverse by Gauss-Jordan elimination, or `None` when the matrix is singular or not
    /// square.
    pub(crate) fn inverse(&self) -> Option<Self> {
        let n = self.rows;
        if self.cols != n {
            return None;
        }
        let mut work = self.clone();
        let mut inverse = Self::from_fn(n, n, |row, col| u8::from(row == col));
        for pivot_col in 0..n {
            let pivot_row = (pivot_col..n).find(|&row| work.get(row, pivot_col) != 0)?;
            work.swap_rows(pivot_row, pivot_col)?;
            inverse.swap_rows(pivot_row, pivot_col)?;
            let scale = gf256::inv(work.get(pivot_col, pivot_col))?;
            work.scale_row(pivot_col, scale)?;
            inverse.scale_row(pivot_col, scale)?;
            for row in (0..n).filter(|&row| row != pivot_col) {
                let factor = work.get(row, pivot_col);
                if factor != 0 {
                    work.add_scaled_row(row, pivot_col, factor)?;
                    inverse.add_scaled_row(row, pivot_col, factor)?;
                }
            }
        }
        Some(inverse)
    }

    /// `self · other`, or `None` when the shapes do not chain.
    pub(crate) fn product(&self, other: &Self) -> Option<Self> {
        if self.cols != other.rows {
            return None;
        }
        Some(Self::from_fn(self.rows, other.cols, |row, col| {
            (0..self.cols).fold(0, |sum, k| {
                sum ^ gf256::mul(self.get(row, k), other.get(k, col))
            })
        }))
    }

    fn swap_rows(&mut self, a: usize, b: usize) -> Option<()> {
        for col in 0..self.cols {
            let first = self.get(a, col);
            let second = self.get(b, col);
            self.set(a, col, second)?;
            self.set(b, col, first)?;
        }
        Some(())
    }

    fn scale_row(&mut self, row: usize, factor: u8) -> Option<()> {
        for col in 0..self.cols {
            self.set(row, col, gf256::mul(self.get(row, col), factor))?;
        }
        Some(())
    }

    /// Row `target` += `factor` · row `source`.
    fn add_scaled_row(&mut self, target: usize, source: usize, factor: u8) -> Option<()> {
        for col in 0..self.cols {
            let sum = self.get(target, col) ^ gf256::mul(factor, self.get(source, col));
            self.set(target, col, sum)?;
        }
        Some(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inverse_times_matrix_is_identity() {
        let matrix = Matrix::from_fn(4, 4, |row, col| gf256::pow(2, (row + 1) * col));
        let inverse = matrix.inverse().unwrap();
        let identity = Matrix::from_fn(4, 4, |row, col| u8::from(row == col));
        assert_eq!(inverse.product(&matrix).unwrap(), identity);
        assert_eq!(matrix.product(&inverse).unwrap(), identity);
    }

    #[test]
    fn singular_matrix_has_no_inverse() {
        let matrix = Matrix::from_fn(2, 2, |_, col| [3, 5][col]);
        assert_eq!(matrix.inverse(), None);
    }

    // The empty system has the empty inverse, and chains only with shapes of zero inner size.
    #[test]
    fn empty_matrix_is_its_own_inverse() {
        let empty = Matrix::from_fn(0, 0, |_, _| 1);
        assert_eq!(empty.inverse(), Some(empty.clone()));
        assert_eq!(empty.product(&empty), Some(empty.clone()));
        assert_eq!(empty.product(&Matrix::from_fn(1, 1, |_, _| 1)), None);
    }

    // [a]⁻¹ is [a⁻¹]: 0x8E·2 = 1 under 0x11D (0x8E·2 = 0x11C, reduced by 0x11D to 1).
    #[test]
    fn one_by_one_inverse_is_the_field_inverse() {
        let two = Matrix::from_fn(1, 1, |_, _| 2);
        assert_eq!(two.inverse(), Some(Matrix::from_fn(1, 1, |_, _| 0x8E)));
        assert_eq!(Matrix::from_fn(1, 1, |_, _| 0).inverse(), None);
    }

    // A non-square matrix has no inverse; its product is defined only when the shapes chain.
    #[test]
    fn non_square_matrix_has_no_inverse_and_chains_by_shape() {
        let wide = Matrix::from_fn(2, 3, |row, col| u8::try_from(row * 3 + col + 1).unwrap());
        assert_eq!(wide.inverse(), None);
        assert_eq!(wide.product(&wide), None);
        let tall = Matrix::from_fn(3, 1, |_, _| 1);
        // Row sums by XOR: 1 ^ 2 ^ 3 = 0 and 4 ^ 5 ^ 6 = 7.
        assert_eq!(
            wide.product(&tall),
            Some(Matrix::from_fn(2, 1, |row, _| [0, 7][row]))
        );
    }

    // A zero on the diagonal makes elimination swap rows: [[0, 1], [1, 0]] is its own inverse, and
    // [[0, 3], [5, 7]]'s inverse checks out both ways.
    #[test]
    fn a_zero_pivot_is_found_by_swapping_rows() {
        let swap = Matrix::from_fn(2, 2, |row, col| u8::from(row != col));
        assert_eq!(swap.inverse(), Some(swap.clone()));
        let matrix = Matrix::from_fn(2, 2, |row, col| [[0, 3], [5, 7]][row][col]);
        let inverse = matrix.inverse().unwrap();
        let identity = Matrix::from_fn(2, 2, |row, col| u8::from(row == col));
        assert_eq!(inverse.product(&matrix).unwrap(), identity);
        assert_eq!(matrix.product(&inverse).unwrap(), identity);
    }
}
