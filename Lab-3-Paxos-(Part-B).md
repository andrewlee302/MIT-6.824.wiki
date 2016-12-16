## Strong consistency. 
Assuming two sequential operations, a Write followed by a Read, the Read op should observe the value that Write op modified right now. If a Read operation occurs after a write op, it should see the changes. Although there may be more than one write executed before a read op, the read op is sensitive to all the write ops previously

## Paxos instances for State Machine

```
// KVPaxos
px Paxos
seq int // seq for next req
content map[string]string

// Apply the log to key-value content
Apply (op) {
  if op.Op == PUT {
    content[op.Key] = op.Value
  } else {
  content[op.Key] += op.Value
  }
}

TryDecide (op) {err, value}{
  chosen = false
  while !chosen {
    timeout = 0
    sleep_interval = 5
    px.Start(seq, op)
    while {
      fate, _op := px.Status(seq)
      switch (fate) {
        case Decided:
        {
          px.Done(seq)
          if _op.Id == op.Id {
            if _op.Method == GET {
              if v, ok := content[op.Key]; ok {
                return OK, v
              } else {
                return ErrNoKey, ""
              }
            }
            chosen = true
          }
          Apply(_op)
          seq++
          break
        } // END case Decided
        case Pending: 
        {
          if timeout >= a_minute
            return ErrPending,""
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

