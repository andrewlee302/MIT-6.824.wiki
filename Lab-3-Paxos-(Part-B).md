## Strong consistency. 
Assuming two sequential operations, a Write followed by a Read, the Read op should observe the value that Write op modified right now. If a Read operation occurs after a write op, it should see the changes. Although there may be more than one write executed before a read op, the read op is sensitive to all the previous write ops.

## Paxos instances for State Machine

```
// KVPaxos
px Paxos
seq int // seq for next req
content map[string]string

// Apply the log to key-value content
Apply (op) {
  switch (op.Op) {
    case PUT: content[op.Key] = op.Value
    case Append: content[op.Key] += o.Value
    default: // GET nothing
  }
}

TryDecide (op) {err, value}{
  lock.Guard()
  chosen = false
  while !chosen {
    timeout = 0
    sleep_interval = 5
    px.Start(seq, op)
  INNER:
    while {
      fate, _op := px.Status(seq)
      switch (fate) {
        case Decided:
        {
          px.Done(seq)
          Apply(_op)
          seq++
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
          break INNER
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
  return TryDecide(op)
}

PutAppend (op) {
  return TryDecide(op)
}
```

There is a bug here if we want keep to at-most-once semantics for operations. When a req (R1) is chosen by a paxos instance (Seq x) and applied by Server A (now Seq of A is x + 1), but replied with a failure. The req is then resent to another paxos server B for a retry. We should have thought the retry will be found and not be replayed if it have been chosen before. Like the code above, we check whether the chosen op is the same with the req op or not. But if the chosen op have been learned through the other req (R2) received by B (Seq is y, y > x) and Seq of B gets up to y + 1, the R1 won't be found because the ops with Seq after y aren't likely to be the same with it. Thus R1 will be proposed and chosen again, which violates the at-most-once semantics.
So we must keep the history chosen ops for discarding repeated ops. There are two solutions for figuring it out.

1. Keep all the ids of chosen ops in a set, check whether new req have been chosen yet. 
```
history map[int64]string

Apply (op) {
  switch (op.Op) {
    case PUT: content[op.Key] = op.Value
    case Append: content[op.Key] += o.Value
    default: history[op.Id] = content[op.Key]; return // For get the data then.
  }
  history[op.Id] = "" // For dedup PUT/APPEND op
}

TryDecide (op) {err, value}{
  lock.Guard()
  if v, ok := history[op.Id]; ok {
    return OK, v
  }
  ...
}
```
The above solution keep the corresponding values for chosen GET ops, which can give the state at the time when the GET op was chosen. The old values will occupy a lot of memory space, so we can slack the semantics of GET op. We can return the state whose Seq isn't less than one of the chosen GET op, which means GET op could get the latest value. It make sense only if we don't return the states that is stale than the chosen GET op. So we can refine the code as follows.
```
history map[int64]bool

Apply (op) {
  switch (op.Op) {
    case PUT: content[op.Key] = op.Value
    case Append: content[op.Key] += o.Value
    default: // nothing
  }
  history[op.Id] = true
}

TryDecide (op) {err, value}{
  lock.Guard()
  if _, ok := history[op.Id]; ok {
    if op.Op == GET {
      return OK, content[op.Key]
    }else {
      return OK, ""
    }
  }
  ...
}
```

The memory will also be expanded rapidly in proportion to the number of receiving reqs, which is not practical. We can discard some old history information, which could violate the at-most-once semantics with a lower possibility.

2. To shrink the memory the above solution use, we can use the client id...
