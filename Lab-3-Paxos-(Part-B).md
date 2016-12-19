## Strong consistency. 
Assuming two sequential operations, a Write op (W1) followed by a Read (R1), R1 should observe the value that W1 modified right now. Although there may be other write op (W2,..., Wi) executed concurrently before R1, the read op is sensitive to all the previous write ops. It make sense that any states after the W1 is returned by R1.

## Paxos instances for State Machine
If we regard an operation as a state which should be chosen by a group, we can construct a state machine, the state of which is an op, and the sequence is the order of execution on the kv store system. 

A paxos instance can decide a chosen op requested by one client. To identify the different ops, id of op is required. To keep the state machine moving and the consensual sequence in the system, we should ensure the following rules of sequence.

1. The sequential ops emitted by one client should be kept the order in the system. I.e. W2 is emitted after W1 is returned, the order W1->W2 should be reflected in the system, which doesn't mean there shouldn't be any actions between the two.
2. The order of concurrent ops should be decided by the system, and the order is seen the same by every available server. 

So the problem here is how to set the sequence number of one operation. If there is always one available server, the seq just keeps increasing for every receiving reqs. Unfortunately, the assumption is impossible in our FT model. One req could be received by different server for retrying. 
If a req (R1) is return with a failure, we have no idea whether it's chosen by the paxos instance and the its Seq (Seq1) if it's chosen. There are several questions here as follows.
 
1. The unchosen concurrent reqs should keep away from the positions of the chosen ops. Fortunately, the paxos algo has ensured the paxos instance of Seq1 couldn't be corrupted by other concurrent reqs.
2. Another server which receiving R1 should figure it out whether it's chosen and the corresponding Seq if chosen, otherwise it could execute it repeated.
3. How do the servers which have no idea the chosen ops learn them and then move on.

Here is the idea to solve it, every paxos server keeps an own seq number (Init value is 0). Use the own Seq as receiving req to decide among the group, if the Seq paxos instance is decided, we could judge whether it's the op that we want to execute via the id (Question 2 whether it's chosen). If it is not, we know that there are earlier ops have been chosen, which is learned by itself (Question 3). Then we could increase the Seq to propose again until we know it's really been decided and the Seq of it(Question 2).  If the server wait too much time to get the decision info (E.g. network partition), we retransmit it to another server. The Seq of this server maybe lag behind the latest Seq number, but it's ok we use the same strategy in the former server. (TODO) We can prove that the max Seq is the Seq of next chosen op and the sequence satisfies the rules of order above.

There is another question for GET op. Since GET op has no effect to kv store, should it be recorded through a paxos consensus instance? Not really. But it is required to know the position in the state machine for returning a consistent value. But how do we know the position in a server? We needs to propose something without side effect to learn the previous value, moreover to check when something is decided. Obviously, the GET op self is a good choice. So we use the GET op to be proposed and check it using its id.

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

### At-most-once semantics
There is a bug here if we want keep to at-most-once semantics for operations. When a req (R1) is chosen by a paxos instance (Seq x) and applied by Server A (now Seq of A is x + 1), but replied with a failure. The req is then resent to another paxos server B for a retry. We should have thought the retry will be found and not be replayed if it have been chosen before. Like the code above, we check whether the chosen op is the same with the req op or not. But if the chosen op have been learned through the other req (R2) received by B (Seq is y, y > x) and Seq of B gets up to y + 1, the R1 won't be found because the ops with Seq after y aren't likely to be the same with it. Thus R1 will be proposed and chosen again, which violates the at-most-once semantics.
So we must keep the history chosen ops for discarding repeated ops. There are two solutions for figuring it out.

#### Solution 1
Keep all the ids of chosen ops in a set, check whether new req have been chosen yet. 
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
The above solution keeps the corresponding values for chosen GET ops, which can give the state at the time when the GET op was chosen. The old values will occupy a lot of memory space, so we can slack the semantics of GET op. We can return the state whose Seq isn't less than one of the chosen GET op, which means GET op could get the latest value. It make sense only if we don't return the states that is stale than the chosen GET op (It's ensured in the earliest design). So we can refine the code as follows.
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

#### Solution 2
If a client emits several requests, we can reduce the memory consumption by tagging the reqs with client id and an auto-increasing number C_Seq. Then we can check whether it has been chosen before through comparing it with the max C_Seq of the corresponding client id. If it's less than C_Seq, we can be sure it has been chosen and applied previously. `We should notice an assumption should be ensured that the reqs emitted by a same client are one by one, i.e. sequential`. We can ensure the sequential semantics by mutex lock or leave the assumption to users to implement. The implementation is omitted here.