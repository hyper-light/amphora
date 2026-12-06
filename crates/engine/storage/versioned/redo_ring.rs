//! The redo ring (CP-T1.3): the home of the versioned storage's ring-buffered redo lanes, kept
//! apart from [`super::redo`] so the lane that builds it changes no file another lane writes.
//! Empty until that lane lands its first type.
