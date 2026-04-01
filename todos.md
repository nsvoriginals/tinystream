
## The First Principles Approach
1. **The problem to solve**
2. **The constraints and requirements**
3. **The conceptual approach**
4. **Checkpoints to verify your understanding**

## Phase 1: The Append-Only Log (The Foundation)

### Problem Statement
We need to store messages durably, with fast writes, and allow reading from any position. This is the **core of Kafka**.

### First Principles Questions to Consider

**Q1: How do we store messages on disk so that writes are always fast?**

Think about:
- What operation is disks good at? (Sequential vs Random)
- What happens if we write to the end of a file vs writing in the middle?
- How do we know where the next message should go?

**Q2: How do we identify each message uniquely?**

Consider:
- If messages are in sequence, what natural identifier can we use?
- How does a consumer tell the broker "give me the next message"?
- What's the simplest way to represent position in a log?

**Q3: How do we read a specific message without scanning the whole file?**

Think about:
- If messages have variable lengths, how do we know where one ends and next begins?
- What information must we store with each message?
- Is there a way to jump directly to a message without reading everything before it?

### Your Task 1: Define the Message Structure

**Requirements:**
- Each message needs an identifier (offset)
- Each message needs a timestamp
- Messages can have a key (optional)
- Messages have a value (the actual data)
- Need to know the size of each message for reading/writing

**Your Todo:**
1. Create a `Record` struct with appropriate fields
2. Decide what data types to use (think about serialization needs)
3. Consider: How will you write this to disk? How will you read it back?
4. Add a method to calculate the size of a record

**Checkpoint Questions:**
- Can you reconstruct a record if you only have its bytes?
- How do you know where one record ends and next begins?
- What's the role of offset? Is it stored or implied by position?

### Your Task 2: Implement a Single Log File

**Requirements:**
- Append messages to the end of a file
- Read a message by its offset
- Handle file not existing (create it)
- Handle reading beyond the end (return "no message")

**Your Todo:**
1. Create a `Log` struct that manages a single file
2. Implement `append(record) -> offset`
3. Implement `read(offset) -> Option<Record>`
4. Keep track of current offset (where next write will go)

**Things to think about:**
- How do you write a record to disk? (serialization)
- How do you read it back? (deserialization)
- How do you handle errors (file corruption, incomplete writes)?
- Should you flush to disk immediately or batch? Why?

**Test your understanding:**
- Write 5 messages, read them all back. Did you get the correct offsets?
- Try reading offset that doesn't exist. Does it handle gracefully?
- Restart your program. Can you recover the last offset?

### Phase 2: Segmented Logs (Managing Growth)

### Problem
A single file will grow indefinitely. At some point, it becomes:
- Hard to manage
- Slow to clean up old data
- Risky to delete (what if a consumer is reading?)

### First Principles Questions

**Q1: How do we split a logical log into manageable pieces?**

Consider:
- What's a good size for a segment? Too small? Too large?
- How do consumers know which segment contains their offset?
- How do we maintain the illusion of a single, continuous log?

**Q2: How do we clean up old data?**

Think about:
- When is a segment safe to delete?
- What happens if a consumer is reading a segment we want to delete?
- How does the system know which segments are "old"?

**Q3: How do we find a message by offset across multiple segments?**

Consider:
- If you have offsets 0-999 in segment 0, 1000-1999 in segment 1...
- Given offset 1500, how do you know it's in segment 1?
- What data structure helps you find the right segment?

### Your Task 3: Implement Segments

**Requirements:**
- Split log into segments when they reach a size limit (e.g., 1MB for testing)
- Each segment has a start offset (the first offset it contains)
- The active segment is the one receiving writes
- Old segments become read-only

**Your Todo:**
1. Create a `Segment` struct that represents one file
2. Track the start and end offsets for each segment
3. When active segment reaches size limit, create a new segment
4. Implement `append` that writes to active segment
5. Implement `read` that finds the right segment and reads from it

**Things to think about:**
- How do you find which segment contains a given offset?
- What's the most efficient way to store segment metadata?
- How do you recover segment information on startup?

**Test your understanding:**
- Write enough messages to create multiple segments
- Read messages from different segments
- What happens if you try to append after creating new segment?

### Phase 3: Partition (The Unit of Parallelism)

### Problem
A single log is limited by one disk's capacity and throughput. We need to shard data across multiple logs.

### First Principles Questions

**Q1: What is a partition conceptually?**

Think:
- A partition is an independent, ordered log
- How do we decide which partition a message goes to?
- What's the relationship between a partition and a segment?

**Q2: How do we achieve parallelism with partitions?**

Consider:
- If we have multiple partitions, can we write to all of them simultaneously?
- Can consumers read from multiple partitions in parallel?
- What's the trade-off with having many partitions?

**Q3: How does a producer choose a partition?**

Think about:
- If a message has a key, all messages with same key must go to same partition (why?)
- If no key, how do we distribute load?
- What happens if we add/remove partitions (hard problem - don't implement yet)?

### Your Task 4: Implement Partition

**Requirements:**
- A partition is a container for segments
- Partition maintains its own offsets independently
- Partition can be written to and read from

**Your Todo:**
1. Create a `Partition` struct that manages multiple segments
2. Implement `append(value, key) -> offset`
3. Implement `read(offset) -> Option<Record>`
4. Handle the case where offset might be in a closed segment

**Things to think about:**
- How does a partition know its current offset?
- What happens if you try to read an offset that has been cleaned up?
- How do you ensure sequential consistency within a partition?

### Phase 4: Topic (The Logical Group)

### Problem
Users don't want to think about partitions. They want to send messages to a "topic" and let the system handle distribution.

### First Principles Questions

**Q1: What is a topic?**

Think:
- A topic is just a name that groups partitions
- How does the system know which partitions belong to which topic?
- What metadata do we need to store?

**Q2: How do we create topics?**

Consider:
- Topics can have a configurable number of partitions
- How do we store this configuration?
- What happens to existing partitions if we increase partition count?

### Your Task 5: Implement Topic

**Requirements:**
- Topic has a name and a list of partitions
- Can create a topic with N partitions
- Can get a partition by key (consistent hashing)
- Can get all partitions

**Your Todo:**
1. Create a `Topic` struct
2. Create a `TopicManager` that manages multiple topics
3. Implement `create_topic(name, partition_count)`
4. Implement `get_partition(topic, key) -> partition_id`

**Things to think about:**
- What's a good hashing function for keys?
- How do you ensure the same key always gets the same partition?
- How do you handle messages without keys?

### Phase 5: The Broker (The Server)

### Problem
We have all the pieces, but they need to be exposed to producers and consumers over the network.

### First Principles Questions

**Q1: What is a broker's responsibility?**

Think:
- Store partitions
- Handle produce requests
- Handle consume requests
- Track consumer offsets (simplified for now)

**Q2: How do we communicate?**

Consider:
- TCP or UDP? Why?
- What protocol? JSON? Binary?
- How do we handle multiple concurrent clients?

**Q3: How do we track consumer progress?**

Think:
- Each consumer group needs its own offset per partition
- Where do we store these offsets?
- What happens if a consumer crashes?

### Your Task 6: Implement Basic Network Protocol

**Requirements:**
- Accept TCP connections
- Parse simple commands (produce, consume)
- Return appropriate responses
- Handle multiple connections concurrently

**Your Todo:**
1. Define a simple protocol (JSON over TCP is fine for now)
2. Implement a server that listens on a port
3. For each connection, read commands and execute them
4. For produce: write to the appropriate partition
5. For consume: read from the appropriate partition

**Things to think about:**
- How do you parse commands that might arrive in multiple packets?
- How do you handle errors (topic not found, partition error)?
- What's the simplest possible response format?

### Phase 6: Consumer Groups (The Magic)

### Problem
We need to support both point-to-point (load balancing) and pub-sub (broadcast) models.

### First Principles Questions

**Q1: What is a consumer group?**

Think:
- A group of consumers that share the workload
- Each partition is assigned to exactly one consumer in the group
- Different groups are independent

**Q2: How do we track offsets per group?**

Consider:
- Group A might be at offset 100, Group B at offset 50 for the same partition
- Where do we store this state?
- How do we recover after restart?

**Q3: How do we handle rebalancing?**

Think:
- What happens when a consumer joins/leaves the group?
- How do we reassign partitions?
- This is complex - start simple with static assignment

### Your Task 7: Implement Consumer Groups (Simplified)

**Requirements:**
- Track offsets per (group, topic, partition)
- Multiple groups can consume same topic independently
- Simple static partition assignment (no dynamic rebalancing)

**Your Todo:**
1. Create a `ConsumerGroup` struct
2. Store offsets in memory (for now, we'll add persistence later)
3. When consuming, use stored offset to know where to read
4. After consuming, update the offset

**Things to think about:**
- How do you ensure at-least-once delivery?
- What happens if consumer crashes after reading but before committing offset?
- How do you prevent the same message from being processed twice?

## Progressive Implementation Strategy

### Step 1: Build in Memory First
Don't worry about persistence initially:
1. Start with in-memory storage (Vec<Record>)
2. Get the API right
3. Understand the flow

### Step 2: Add File Persistence
1. Write to a single file
2. Read from the same file
3. Handle recovery on restart

### Step 3: Add Segmentation
1. Split when file size exceeds limit
2. Handle reading from old segments
3. Implement cleanup

### Step 4: Add Partitioning
1. Multiple partitions per topic
2. Key-based routing
3. Independent offsets

### Step 5: Add Networking
1. Simple TCP server
2. JSON protocol
3. Concurrent clients

### Step 6: Add Consumer Groups
1. Offset tracking
2. Multiple independent groups
3. Simple assignment

## Verification Checkpoints

### Checkpoint 1: Storage Works
- [ ] Can write 1000 messages
- [ ] Can read them back in order
- [ ] Can read by offset
- [ ] Messages survive restart

### Checkpoint 2: Segments Work
- [ ] Creates new segment after limit
- [ ] Can read across segment boundaries
- [ ] Can delete old segments safely

### Checkpoint 3: Partitions Work
- [ ] Same key always goes to same partition
- [ ] Can write to multiple partitions concurrently
- [ ] Can read from specific partition

### Checkpoint 4: Network Works
- [ ] Server accepts connections
- [ ] Can produce from client
- [ ] Can consume from client
- [ ] Multiple clients work simultaneously

### Checkpoint 5: Consumer Groups Work
- [ ] Two groups can read same topic independently
- [ ] Within a group, messages are load-balanced
- [ ] Offsets persist across restarts

