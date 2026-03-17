# Concurrent Datalog Query Engine

A multi-threaded Datalog query evaluation engine implemented in Java. This project was developed as part of a Concurrent Programming university course.

The core of the repository is the **`ParallelDeriver`**, a concurrent execution engine capable of evaluating multiple Datalog queries in parallel while supporting external "Oracles" for custom, long-running predicate resolution.

*Note: The parser (BNFC/ANTLR), abstract syntax tree, and the single-threaded baseline (`SimpleDeriver`) were provided as part of the assignment framework at 'Concurrent Programming' course at University of Warsaw.
My specific task and contribution to this project was the design and implementation of the concurrent engine (`src/main/java/cp2025/engine/ParallelDeriver.java`).*

## Features

* **Multi-threaded Query Evaluation:** Parallelizes Datalog query processing using a fixed thread pool. Each query is evaluated in its own thread.
* **Shared Memoization (Global State):** Threads share a concurrent state (`ConcurrentHashMap`) to store already evaluated statements (both derivable and non-derivable). If one thread proves or disproves a statement, other threads can immediately reuse this result.
* **Cross-Thread Interruption:** If a thread discovers the truth value of a statement (`Atom`) that is currently being evaluated by another thread, it sends an interrupt signal to that specific thread. This immediately halts redundant computation (especially crucial when evaluating long-running Oracle predicates) without causing memory leaks or crashing the entire application.
* **Cycle Detection:** Identifies cycles in Datalog rules locally within each thread's derivation path to prevent infinite recursion.
* **External Oracle Support:** Integrates with an `AbstractOracle` interface to resolve predicates outside of the standard Datalog rule set.

## Datalog Syntax

The engine parses simplified Datalog files consisting of three sections: `Constants`, `Rules`, and `Queries`.

```text
Constants: a, b, c, d, e
Rules:    
    arc(a, b) :- .
    reach(X, Y) :- arc(X, Y).
    reach(X, Z) :- reach(X, Y), reach(Y, Z).
Queries: 
    reach(a, e), reach(a, b)
```

* **Constants**: Lowercase alphanumeric strings.
* **Variables**: Uppercase alphanumeric strings (used in rules).
**Rules**: Define implications. E.g., head :- body.. A rule without a body (:- .) acts as a base fact.

## Prerequisites
* **Java 21** or higher 
* **Maven** (A Maven Wrapper mvnw is included in the repository)
* **make** (optional, for convenience)

## Building

The project uses Maven for dependency management and building, but a handy **Makefile** is provided.
To compile the project and generate the parser files (via ANTLR), run:

```sh
make all
```

*or using Maven directly*:

```sh
/mvnw compile assembly:single -f pom.xml || \
		(echo "Sometimes the first build fails with 'release version 21 not supported', so compile again:";\
		 ./mvnw compile assembly:single -f pom.xml)
```

## Running

### Running examples

to run predefined examples run:
```bash
make exampels
```

### Running tests

```bash
make test
```

## Architecture of `ParallelDeriver`

The `ParallelDeriver` operates using a thread pool (`ExecutorService`) where the number of threads is defined by the user (up to the number of queries).

1. **`SharedState`**: A thread-safe class holding the `knownStatements` map and an `activeThreads` registry. It keeps track of which thread is calculating which statement.
2. **`LocalDeriver`**: The recursive top-down resolution engine running inside each worker thread. It handles the unification of rules and variables.
3. **Smart Interruption Handling**: The most challenging aspect of the implementation. A thread can be interrupted for two reasons:
    * **Global Abort**: The main thread was interrupted (e.g., application shutdown). All tasks immediately throw `InterruptedException`.
    * **Result Discovery**: Another thread resolved a statement that the current thread was blocking on. The current thread catches the interrupt, checks the `SharedState` for the newly discovered result, and seamlessly integrates it into its own derivation tree, effectively skipping redundant calculations.
