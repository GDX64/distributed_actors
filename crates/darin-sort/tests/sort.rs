//! Sorting on a driver node and several worker nodes, connected by an
//! in-memory network.
//!
//! To cover:
//! - numbers spread over every worker node come back in order
//! - empty input, fewer numbers than workers, and many duplicates
//! - a second sort on the same coordinator, and one refused while another runs
//! - a lost worker node fails the sort, not the coordinator
