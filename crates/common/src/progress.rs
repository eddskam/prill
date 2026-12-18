//! Names shared by the Results service (which publishes live progress) and
//! the BFF (which forwards it to browsers).

use std::fmt::Display;

/// The Redis pub/sub channel carrying a run's progress snapshots.
pub fn channel(run_id: impl Display) -> String {
    format!("run:{run_id}:progress")
}

/// The run id in a progress channel name, if it is one.
pub fn run_id_of(channel: &str) -> Option<&str> {
    channel.strip_prefix("run:")?.strip_suffix(":progress")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trips() {
        let c = channel("0193");
        assert_eq!(c, "run:0193:progress");
        assert_eq!(run_id_of(&c), Some("0193"));
        assert_eq!(run_id_of("other"), None);
    }
}
