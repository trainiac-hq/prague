pub type Pace {
  Pace(retry_first_ms: Int, retry_longest_ms: Int, session_seconds: Int)
}

pub const usual =
  Pace(retry_first_ms: 1000, retry_longest_ms: 60_000, session_seconds: 45)
