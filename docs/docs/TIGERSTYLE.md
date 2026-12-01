# Java TigerStyle

*Adapted from the original TigerBeetle TigerStyle guidelines for Java.*

## The Essence Of Style

> “There are three things extremely hard: steel, a diamond, and to know one's self.” — Benjamin
> Franklin

Coding style is evolving. A collective give-and-take at the intersection of
engineering and art. Numbers and human intuition. Reason and experience. First principles and
knowledge. Precision and poetry. Just like music. A tight beat. A rare groove. Words that rhyme and
rhymes that break. Biodigital jazz. This is what we've learned along the way. The best is yet to
come.

## Why Have Style?

Another word for style is design.

> “The design is not just what it looks like and feels like. The design is how it works.” — Steve
> Jobs

Our design goals are safety, performance, and developer experience. In that order. All three are
important. Good style advances these goals. Does the code make for more or less safety, performance
or developer experience? That is why we need style.

Put this way, style is more than readability, and readability is table stakes, a means to an end
rather than an end in itself.

> “...in programming, style is not something to pursue directly. Style is necessary only where
> understanding is missing.” ─ [Let Over
> Lambda](https://letoverlambda.com/index.cl/guest/chap1.html)

This document explores how we apply these design goals to coding style. First, a word on simplicity,
elegance and technical debt.

## On Simplicity And Elegance

Simplicity is not a free pass. It's not in conflict with our design goals. It need not be a
concession or a compromise.

Rather, simplicity is how we bring our design goals together, how we identify the “super idea” that
solves the axes simultaneously, to achieve something elegant.

> “Simplicity and elegance are unpopular because they require hard work and discipline to achieve” —
> Edsger Dijkstra

Contrary to popular belief, simplicity is also not the first attempt but the hardest revision. It's
easy to say “let's do something simple”, but to do that in practice takes thought, multiple passes,
many sketches, and still we may have to [“throw one
away”](https://en.wikipedia.org/wiki/The_Mythical_Man-Month).

The hardest part, then, is how much thought goes into everything.

We spend this mental energy upfront, proactively rather than reactively, because we know that when
the thinking is done, what is spent on the design will be dwarfed by the implementation and testing,
and then again by the costs of operation and maintenance.

An hour or day of design is worth weeks or months in production:

> “the simple and elegant systems tend to be easier and faster to design and get right, more
> efficient in execution, and much more reliable” — Edsger Dijkstra

## Technical Debt

What could go wrong? What's wrong? Which question would we rather ask? The former, because code,
like steel, is less expensive to change while it's hot. A problem solved in production is many times
more expensive than a problem solved in implementation, or a problem solved in design.

Since it's hard enough to discover showstoppers, when we do find them, we solve them. We don't allow
potential array-copy latency spikes, excessive garbage collection, or exponential algorithms to slip through.

> “You shall not pass!” — Gandalf

In other words, we have a “zero technical debt” policy. We do it right the first time. This
is important because the second time may not transpire, and because doing good work, that we can be
proud of, builds momentum.

We know that what we ship is solid. We may lack crucial features, but what we have meets our design
goals. This is the only way to make steady incremental progress, knowing that the progress we have
made is indeed progress.

## Safety

> “The rules act like the seat-belt in your car: initially they are perhaps a little uncomfortable,
> but after a while their use becomes second-nature and not using them becomes unimaginable.” —
> Gerard J. Holzmann

[NASA's Power of Ten — Rules for Developing Safety Critical
Code](https://spinroot.com/gerard/pdf/P10.pdf) will change the way you code forever. To expand:

- Use **only very simple, explicit control flow** for clarity. **Do not use recursion** to ensure
  that all executions that should be bounded are bounded. Use **only a minimum of excellent
  abstractions** but only if they make the best sense of the domain. Abstractions are [never zero
  cost](https://isaacfreund.com/blog/2022-05/). Every abstraction introduces the risk of a leaky
  abstraction.

- **Put a limit on everything** because, in reality, this is what we expect—everything has a limit.
  For example, all loops and all queues must have a fixed upper bound to prevent infinite loops or
  tail latency spikes. This follows the [“fail-fast”](https://en.wikipedia.org/wiki/Fail-fast)
  principle so that violations are detected sooner rather than later. Where a loop cannot terminate
  (e.g. an event loop), this must be asserted.

- Use explicitly sized Java primitive types: `byte`, `short`, `int`, and `long`. Choose
  their width according to the range of the domain. Java integer types are signed. Use
  `Math.addExact`, `Math.multiplyExact`, and `Math.toIntExact` when overflow or narrowing
  would violate correctness. Never rely on accidental integer overflow.

- **Assertions detect programmer errors. Unlike operational errors, which are expected and
  must be handled, assertion failures are unexpected.** Never continue with potentially
  corrupted state. Fail fast, and terminate or isolate the affected component if its
  invariants cannot be trusted. Assertions downgrade correctness bugs into liveness bugs.

  - Java's `assert` keyword is disabled by default. **Use always-enabled invariant checks**
    for production correctness. In these guidelines, `checkInvariant(condition)` denotes
    a project method that throws an unchecked exception on failure.

  - **Assert method arguments and return values, preconditions, postconditions, and
    invariants.** A method must not operate blindly on data it has not checked. Target an
    average of at least two meaningful assertions per substantive method. Do not manufacture
    checks merely to meet the target. Validate untrusted input separately from invariants.

  - **[Pair assertions](https://tigerbeetle.com/blog/2023-12-27-it-takes-two-to-contract).** For
    every property you want to enforce, try to find at least two different code paths where an
    assertion can be added. For example, assert validity of data right before writing it to disk,
    and also immediately after reading from disk.

  - On occasion, you may use a blatantly true assertion instead of a comment as stronger
    documentation where the assertion condition is critical and surprising.

  - Split compound assertions: prefer `checkInvariant(a); checkInvariant(b);` over
    `checkInvariant(a && b);`. This gives more precise information if a condition fails.

  - Assert implications explicitly:

    ```java
    if (a) {
        checkInvariant(b);
    }
    ```

  - **Assert the relationships between constants** to document and enforce subtle
    invariants. Java has no general-purpose compile-time assertion mechanism. Use types
    and build-time checks where possible, and always-enabled checks during class
    initialization or startup for relationships that cannot be checked by the compiler.

  - **The golden rule of assertions is to assert the _positive space_ that you do expect AND to
    assert the _negative space_ that you do not expect** because where data moves across the
    valid/invalid boundary between these spaces is where interesting bugs are often found. This is
    also why **tests must test exhaustively**, not only with valid data but also with invalid data,
    and as valid data becomes invalid.

  - Assertions are a safety net, not a substitute for human understanding. With simulation testing,
    there is the temptation to trust the fuzzer. But a fuzzer can prove only the presence of bugs,
    not their absence. Therefore:
    - Build a precise mental model of the code first,
    - encode your understanding in the form of assertions,
    - write the code and comments to explain and justify the mental model to your reviewer,
    - and use deterministic simulation, property-based testing, and fuzzing as the final line
      of defense, to find bugs in your and your reviewer's understanding of code.

- **Bound memory consumption and preallocate predictable working storage at startup.**
  Java uses managed memory and garbage collection, so a universal prohibition on allocation
  is impractical. Avoid unnecessary dynamic allocations on critical execution paths.
  Preallocate fixed-capacity arrays and reusable buffers where practical. Avoid boxing,
  temporary collections, and repeated buffer growth.

  Define allocation budgets for critical paths and verify them through profiling. Do not
  introduce object pools without evidence that they help. Keep ownership explicit and
  account for heap memory, native memory, and garbage collection. Release off-heap resources
  deterministically.

- Declare variables at the **smallest possible scope**, and **minimize the number of variables in
  scope**, to reduce the probability that variables are misused.

- There's a sharp discontinuity between a function fitting on a screen, and having to scroll to
  see how long it is. For this physical reason we enforce a **hard limit of 70 lines per method**.
  Art is born of constraints. There are many ways to cut a wall of code into chunks of 70 lines,
  but only a few splits will feel right. Some rules of thumb:

  * Good function shape is often the inverse of an hourglass: a few parameters, a simple return
    type, and a lot of meaty logic between the braces.
  * Centralize control flow. When splitting a large function, try to keep all switch/if
    statements in the "parent" function, and move non-branchy logic fragments to helper
    functions. Divide responsibility. All control flow should be handled by _one_ function, the rest shouldn't
    care about control flow at all. In other words,
    ["push `if`s up and `for`s down"](https://matklad.github.io/2023/11/15/push-ifs-up-and-fors-down.html).
  * Similarly, centralize state manipulation. Let the parent function keep all relevant state in
    local variables, and use helpers to compute what needs to change, rather than applying the
    change directly. Keep leaf functions pure.

- Appreciate, from day one, **all compiler warnings at the compiler's strictest applicable
  setting**. Enable `javac -Xlint:all` and treat warnings as errors using `-Werror`.
  Keep necessary suppressions narrow and documented.

- Whenever your program has to interact with external entities, **don't do things directly in
  reaction to external events**. Instead, your program should run at its own pace. Not only does
  this make your program safer by keeping the control flow of your program under your control, it
  also improves performance for the same reason (you get to batch, instead of context switching on
  every event). Additionally, this makes it easier to maintain bounds on work done per time period.

Beyond these rules:

- Compound conditions that evaluate multiple booleans make it difficult for the reader to verify
  that all cases are handled. Split compound conditions into simple conditions using nested
  `if/else` branches. Split complex `else if` chains into `else { if { } }` trees. This makes the
  branches and cases clear. Again, consider whether a single `if` does not also need a matching
  `else` branch, to ensure that the positive and negative spaces are handled or asserted.

- Negations are not easy! State invariants positively. When working with lengths and indexes, this
  form is easy to get right (and understand):

  ```java
  if (index < count) {
      // The invariant holds.
  } else {
      // The invariant doesn't hold.
  }
  ```

  This form is harder, and also goes against the grain of how `index` would typically be compared to
  `count`, for example, in a loop condition:

  ```java
  if (index >= count) {
      // It's not true that the invariant holds.
  }
  ```

- All errors must be handled. Never swallow exceptions or discard their causes. Catch
  exceptions only at meaningful recovery or containment boundaries. Preserve interruption
  when it cannot be propagated. Bound retries and test error-handling paths.

  An [analysis of production failures in distributed data-intensive
  systems](https://www.usenix.org/system/files/conference/osdi14/osdi14-paper-yuan.pdf) found that
  the majority of catastrophic failures could have been prevented by simple testing of error
  handling code.

> “Specifically, we found that almost all (92%) of the catastrophic system failures are the result
> of incorrect handling of non-fatal errors explicitly signaled in software.”

- **Always motivate, always say why**. Never forget to say why. Because if you explain the rationale
  for a decision, it not only increases the hearer's understanding, and makes them more likely to
  adhere or comply, but it also shares criteria with them with which to evaluate the decision and
  its importance.

- **Explicitly pass options to library methods at the call site, instead of relying on
  defaults** when those defaults affect correctness or resource consumption. For example,
  configure a `ThreadPoolExecutor` with an explicit bounded queue and rejection policy
  instead of relying on the unbounded queue of `Executors.newFixedThreadPool`.
  Specify timeouts, character encodings, and rounding modes where they matter.

## Performance

> “The lack of back-of-the-envelope performance sketches is the root of all evil.” — Rivacindela
> Hudsoni

- Think about performance from the outset, from the beginning. **The best time to solve performance,
  to get the huge 1000x wins, is in the design phase, which is precisely when we can't measure or
  profile.** It's also typically harder to fix a system after implementation and profiling, and the
  gains are less. So you have to have mechanical sympathy. Like a carpenter, work with the grain.

- **Perform back-of-the-envelope sketches with respect to the four resources (network, disk, memory,
  CPU) and their two main characteristics (bandwidth, latency).** Sketches are cheap. Use sketches
  to be “roughly right” and land within 90% of the global maximum.

- Optimize for the slowest resources first (network, disk, memory, CPU) in that order, after
  compensating for the frequency of usage, because faster resources may be used many times more. For
  example, a memory cache miss may be as expensive as a disk fsync, if it happens many times more.

- Distinguish between the control plane and data plane. A clear delineation between control plane
  and data plane through the use of batching enables a high level of assertion safety without losing
  performance. See [TigerBeetle’s July 2021 talk on Zig SHOWTIME](https://youtu.be/BH2jvJ74npM?t=1958) for
  examples.

- Amortize network, disk, memory and CPU costs by batching accesses.

- Let the CPU be a sprinter doing the 100m. Be predictable. Don't force the CPU to zig zag and
  change lanes. Give the CPU large enough chunks of work. This comes back to batching.

- Be explicit. Minimize dependence on the compiler to do the right thing for you.

  In particular, extract hot loops into small `static` methods with primitive arguments
  and primitive arrays, without unnecessary access to mutable instance fields. Make
  redundant computations, allocations, and memory access patterns visible to the reader.
  Do not assume the JIT will eliminate allocations or boxing. Verify these assumptions.

- Account for JVM warm-up, allocation rates, garbage collection, and tail latency.
  Prefer predictable data layouts and contiguous primitive storage in computational
  kernels. Use profiling to validate assumptions, not as a substitute for good design.

## Developer Experience

> “There are only two hard things in Computer Science: cache invalidation, naming things, and
> off-by-one errors.” — Phil Karlton

### Naming Things

- **Get the nouns and verbs just right.** Great names are the essence of great code, they capture
  what a thing is or does, and provide a crisp, intuitive mental model. They show that you
  understand the domain. Take time to find the perfect name, to find nouns and verbs that work
  together, so that the whole is greater than the sum of its parts.

- Use `lowerCamelCase` for methods, fields, parameters, and local variables.
  Use `UpperCamelCase` for classes, interfaces, enums, records, and their source file names.
  Use `UPPER_SNAKE_CASE` for constants and lowercase names for packages.

- Do not abbreviate variable names, unless the variable is a primitive integer type used as an
  argument to a sort function or matrix calculation. Use long form arguments in scripts: `--force`,
  not `-f`. Single letter flags are for interactive usage.

- Use proper capitalization for acronyms (`VSRState`, not `VsrState`).

- For the rest, follow idiomatic Java conventions and the project's formatter.

- Add units or qualifiers to variable names, and put the units or qualifiers last, sorted by
  descending significance, so that the variable starts with the most significant word, and ends with
  the least significant word. For example, `latencyMsMax` rather than `maxLatencyMs`. This will
  then line up nicely when `latencyMsMin` is added, as well as group all variables that relate to
  latency.

- Infuse names with meaning. For example, `buffer` is less informative than `readBuffer`
  or `writeBuffer`. Names should reveal the role, lifetime, and ownership of a resource
  where these distinctions matter.

- When choosing related names, try hard to find names with the same number of characters so that
  related variables all line up in the source. For example, as arguments to an array-copy method,
  `source` and `target` are better than `src` and `dest` because they have the second-order effect
  that any related variables such as `sourceOffset` and `targetOffset` will all line up in
  calculations and slices. This makes the code symmetrical, with clean blocks that are easier for
  the eye to parse and for the reader to check.

- When a single function calls out to a helper function or callback, prefix the name of the helper
  function with the name of the calling function to show the call history. For example,
  `readSector()` and `readSectorCallback()`.

- Callbacks go last in the list of parameters where practical. This makes the continuation
  of an operation visible at the call site.

- _Order_ matters for readability (even if it doesn't affect semantics). On the first read, a file
  is read top-down, so put important things near the top. The `main` method goes first.

  Within a class, put constants and fields first, followed by constructors, public
  methods, private methods, and simple nested types. Keep important operations above
  their helpers. If a nested type is complex, make it a top-level type.

  At the same time, not everything has a single right order. When in doubt, consider sorting
  alphabetically, taking advantage of big-endian naming.

- Don't overload names with multiple meanings that are context-dependent. For example, TigerBeetle
  has a feature called _pending transfers_ where a pending transfer can be subsequently _posted_ or
  _voided_. At first, TigerBeetle called them _two-phase commit transfers_, but this overloaded the
  _two-phase commit_ terminology that was used in its consensus protocol, causing confusion.

- Think of how names will be used outside the code, in documentation or communication. For example,
  a noun is often a better descriptor than an adjective or present participle, because a noun can be
  directly used in correspondence without having to be rephrased. Compare `replica.pipeline` vs
  `replica.preparing`. The former can be used directly as a section header in a document or
  conversation, whereas the latter must be clarified. Noun names compose more clearly for derived
  identifiers, e.g. `config.pipelineMax`.

- Java has no named arguments. Use an immutable parameter class or record when arguments
  can be confused, especially when several parameters have the same primitive type.
  Make nullability explicit. Avoid unexplained `null` literals and boolean flags.
  In hot paths, weigh parameter object allocation against the safety it provides.

- Pass dependencies explicitly through constructors, from the most general to the
  most specific. Avoid hidden global state and service location.

- **Write descriptive commit messages** that inform and delight the reader, because your commit
  messages are being read. Note that a pull request description is not stored in the git repository
  and is invisible in `git blame`, and therefore is not a replacement for a commit message.

- Don't forget to say why. Code alone is not documentation. Use comments to explain why you wrote
  the code the way you did. Show your workings.

- Don't forget to say how. For example, when writing a test, think of writing a description at the
  top to explain the goal and methodology of the test, to help your reader get up to speed, or to
  skip over sections, without forcing them to dive in.

- Comments are sentences, with a space after the slash, with a capital letter and a full stop, or a
  colon if they relate to something that follows. Comments are well-written prose describing the
  code, not just scribblings in the margin. Comments after the end of a line _can_ be phrases, with
  no punctuation.

### Cache Invalidation

- Don't duplicate variables or take aliases to them. This will reduce the probability that state
  gets out of sync.

- Java passes primitives and object references by value. Passing an object does not copy
  the object itself, but it may introduce aliases to mutable state. Prefer immutable
  values, explicit ownership, and read-only interfaces where appropriate. Use defensive
  copies at ownership boundaries when necessary.

- Construct large objects directly in constructors or factories without unnecessary
  intermediate objects or array copies. Keep required fields `final` where practical.
  Validate construction invariants and do not allow `this` to escape during construction.

  **Prefer:**

  ```java
  final class Buffer {
      private final byte[] bytes;

      Buffer(int capacityBytes) {
          checkInvariant(capacityBytes > 0);
          this.bytes = new byte[capacityBytes];
      }
  }
  ```

  Over allocating an intermediate array and copying it into a newly allocated internal
  array when ownership can safely be established at construction. Do not eliminate
  defensive copies when the caller retains mutable access.

- **Shrink the scope** to minimize the number of variables at play and reduce the probability that
  the wrong variable is used.

- Calculate or check variables close to where/when they are used. **Don't introduce variables before
  they are needed.** Don't leave them around where they are not. This will reduce the probability of
  a POCPOU (place-of-check to place-of-use), a distant cousin to the infamous
  [TOCTOU](https://en.wikipedia.org/wiki/Time-of-check_to_time-of-use). Most bugs come down to a
  semantic gap, caused by a gap in time or space, because it's harder to check code that's not
  contained along those dimensions.

- Use simpler method signatures and return types to reduce dimensionality at the call
  site and the number of branches that the caller must handle. Return `void` when no
  result is required, `boolean` for binary outcomes, and a domain value when a result
  is required. Represent legitimate absence and failure explicitly. Never hide errors
  merely to simplify a signature.

- Prefer methods that run to completion without yielding control. When a method can
  block, suspend, invoke callbacks, or cross thread boundaries, make ownership and
  synchronization explicit. Preconditions checked before concurrent state changes
  may no longer hold afterward.

- Prefer thread confinement for mutable state. Where sharing is necessary, establish
  correct happens-before relationships using synchronization, volatile publication,
  or appropriate concurrent primitives. Bound concurrency; thread safety alone does
  not guarantee operation-level atomicity.

- Be on your guard for **[buffer bleeds](https://en.wikipedia.org/wiki/Heartbleed)**. This is a
  buffer underflow, the opposite of a buffer overflow, where a buffer is not fully utilized, with
  padding not zeroed correctly. This may not only leak sensitive information, but may cause
  deterministic guarantees required by the system to be violated.

- Use try-with-resources to **group resource acquisition and release** for
  `AutoCloseable` resources. Use `try/finally` for locks and other resources where
  appropriate. Keep resource lifetimes short and visible. Garbage collection does
  not replace deterministic resource cleanup.

### Off-By-One Errors

- **The usual suspects for off-by-one errors are casual interactions between an `index`, a `count`
  or a `size`.** These are all primitive integer types, but should be seen as distinct types, with
  clear rules to cast between them. To go from an `index` to a `count` you need to add one, since
  indexes are _0-based_ but counts are _1-based_. To go from a `count` to a `size` you need to
  multiply by the unit. Again, this is why including units and qualifiers in variable names is
  important.

- Show your intent with respect to division. Java integer division truncates toward zero.
  Use `Math.floorDiv` and `Math.floorMod` when floor semantics are required. Use explicit
  ceiling division or check the remainder for exact division. Account for overflow.

- Prefer half-open intervals, `[startInclusive, endExclusive)`. Test empty ranges,
  first and last elements, and values immediately outside the boundaries.

### Style By The Numbers

- Run the project's Java formatter. Enforce formatting in the build.

- Use 4 spaces of indentation, rather than 2 spaces, as that is more obvious to the eye at a
  distance.

- Hard limit all line lengths, without exception, to at most 100 columns for a good typographic
  "measure". Use it up. Never go beyond. Nothing should be hidden by a horizontal scrollbar. Let
  your editor help you by setting a column ruler. Wrap method signatures, calls, and
  expressions using a formatter configured to agree with the style checker.

  Similar to function length, the motivation behind the number 100 is physical: just enough
  to fit two copies of the code side-by-side on a screen.

- Always add braces to conditional and loop bodies, even for a single statement, for
  consistency and defense in depth against "goto fail;" bugs.

- Avoid wildcard imports and unused imports. Enforce the 70-line method limit and
  the 100-column line limit with a style checker.

### Dependencies

Adopt a **minimal dependencies policy**. Dependencies introduce supply chain, safety,
performance, licensing, and maintenance risks. For foundational infrastructure in
particular, the cost of any dependency is amplified throughout the rest of the stack.

Prefer the Java standard library where adequate. Each additional dependency must justify
its existence. Do not reinvent mature, complex protocols merely to avoid dependencies.
Separate production dependencies from build and test dependencies, and pin versions.

### Tooling

Similarly, tools have costs. A small standardized toolbox is simpler to operate than an
array of specialized instruments each with a dedicated manual. Our primary tool is Java
and its JDK. Invest in the Java toolchain to tackle new problems quickly, with a minimum
of accidental complexity in our development environment.

> “The right tool for the job is often the tool you are already using—adding new tools has a higher
> cost than many people appreciate” — John Carmack

Standardize on a supported JDK, one build system (Maven or Gradle), a Java formatter,
and a small set of static-analysis tools. Keep configurations in version control.
Use Java Flight Recorder for runtime diagnostics and JMH for isolated performance
benchmarks where needed.

Prefer portable build tasks or Java tools over platform-specific scripts when they
improve reproducibility. Standardizing on the Java toolchain reduces dimensionality
as the team grows. This may be slower for one developer in the short term, but makes
for more velocity for the team in the long term.

## The Last Stage

At the end of the day, keep trying things out, have fun, and remember the spirit of
TigerStyle: be fast, be correct, and stay small.

> You don’t really suppose, do you, that all your adventures and escapes were managed by mere luck,
> just for your sole benefit? You are a very fine person, Mr. Baggins, and I am very fond of you;
> but you are only quite a little fellow in a wide world after all!”
>
> “Thank goodness!” said Bilbo laughing, and handed him the tobacco-jar.
