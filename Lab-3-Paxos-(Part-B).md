## Strong consistency. 
Assuming two sequential operations, a Write followed by a Read, the Read op should observe the value that Write op modified right now. If a Read operation occurs after a write op, it should see the changes. Although there may be more than one write executed before a read op, the read op is sensitive to all the write ops previously

## Paxos instances for State Machine

```
// KVPaxos
px Paxos
seq int // seq for next req
content map[string]string

// Apply the log to key-value content
Apply (seq) {
  op := px.chosen_value[seq]
  if op.Op == PUT {
    content[op.Key] = op.Value
  } else {
  content[op.Key] += op.Value
  }
}

TryEmit (op) {bool, value}{
  chosen = false
  while !chosen {
    timeout = 0
    sleep_interval = 5
    px.Start(seq, op)
    while {
      fate, _op := px.Status(seq)
      switch (fate) {
        case Decided {
          px.Done(seq)
          if _op == op {
            if _op.Method == GET {
              return true, content[op.Key]
            }
            chosen = true
          }
          if _op.Method != GET {
            Apply(seq)
          }
          seq++
          break
        } // END case Decided
        case Pending {
          if timeout >= a_minute
            return false, nil
          else {
            sleep sleep_interval
            timeout += sleep_interval
            sleep_interval *= 2
          }
        } // END case Pending
        case Forgotten: // impossible
      } // END switch
    } // END outer while
  } // END outer while
}

Get (op) {
  return TryEmit(op)
}

PutAppend (op) {
  return TryEmit(op)
}
```

