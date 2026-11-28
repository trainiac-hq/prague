import gleam/dict.{type Dict}
import gleam/list

pub opaque type Ledger {
  Ledger(
    older: List(Int),
    newer: List(Int),
    unfinished: Dict(Int, Int),
    bytes: Int,
  )
}

pub fn new() -> Ledger {
  Ledger(older: [], newer: [], unfinished: dict.new(), bytes: 0)
}

pub fn hand_over(ledger: Ledger, offset: Int, bytes: Int) -> Ledger {
  Ledger(
    ..ledger,
    newer: [offset, ..ledger.newer],
    unfinished: dict.insert(ledger.unfinished, offset, bytes),
    bytes: ledger.bytes + bytes,
  )
}

pub fn finish(ledger: Ledger, offset: Int) -> #(Ledger, Result(Int, Nil)) {
  case dict.get(ledger.unfinished, offset) {
    Error(Nil) -> #(ledger, Error(Nil))
    Ok(bytes) ->
      Ledger(
        ..ledger,
        unfinished: dict.delete(ledger.unfinished, offset),
        bytes: ledger.bytes - bytes,
      )
      |> move_on(Error(Nil))
  }
}

fn move_on(
  ledger: Ledger,
  past: Result(Int, Nil),
) -> #(Ledger, Result(Int, Nil)) {
  case ledger.older, ledger.newer {
    [], [] -> #(ledger, past)
    [], newer ->
      move_on(Ledger(..ledger, older: list.reverse(newer), newer: []), past)
    [offset, ..older], newer ->
      case dict.has_key(ledger.unfinished, offset) {
        True -> #(ledger, past)
        False -> move_on(Ledger(..ledger, older:, newer:), Ok(offset))
      }
  }
}

pub fn unfinished(ledger: Ledger) -> Int {
  dict.size(ledger.unfinished)
}

pub fn bytes(ledger: Ledger) -> Int {
  ledger.bytes
}
