//! A panic that reaches us as text.

/// Whether `text` tells of a tokio task that panicked: a client that runs tasks of its own may
/// give a task's `JoinError` only as text (`task <id> panicked …`; a cancelled one reads `task
/// <id> was cancelled`). Such a panic is a bug, and must not pass for an outage (DA-CLUS-18).
pub fn tells_a_panic(text: &str) -> bool {
    text.match_indices("task ").any(|(at, word)| {
        let rest = &text[at + word.len()..];
        let after = rest.trim_start_matches(|c: char| c.is_ascii_digit());
        after.len() < rest.len() && after.starts_with(" panicked")
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_panicked_task_is_told_from_a_cancelled_one() {
        for panicked in [
            "task 12 panicked",
            "task 3 panicked with message \"boom\"",
            "replication worker panicked: task 3 panicked with message \"boom\"",
            "writer task join error: task 7 panicked with message \"boom\"",
        ] {
            assert!(tells_a_panic(panicked), "{panicked}");
        }
        for other in [
            "",
            "task 12 was cancelled",
            "replication worker panicked: task 3 was cancelled",
            "worker already joined",
            "the task panicked",
            "task  panicked",
        ] {
            assert!(!tells_a_panic(other), "{other}");
        }
    }
}
