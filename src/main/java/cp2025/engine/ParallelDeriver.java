package cp2025.engine;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

import cp2025.engine.Datalog.*;

public class ParallelDeriver implements AbstractDeriver {
    private final int numWorkers;


    public ParallelDeriver(int numWorkers) {
        this.numWorkers = numWorkers;
    }

    @Override
    public Map<Atom, Boolean> derive(Program input, AbstractOracle oracle)
            throws InterruptedException {
        int nThreads = Math.min(input.queries().size(), numWorkers);


        // numWorkers <= 0 or no queries in input
        if (nThreads <= 0) {
            return Collections.emptyMap();
        }
        Map<Atom, Boolean> results = new HashMap<>();
        SharedState sharedState = new SharedState(input, oracle);

        // reusable threads
        ExecutorService pool = Executors.newFixedThreadPool(nThreads);

        try {
            List<DeriverTask> tasks = new ArrayList<>();
            for (Atom query : input.queries()) {
                tasks.add(new DeriverTask(sharedState, query));
            }
            List<Future<DerivationResult>> futures = pool.invokeAll(tasks);
            for (int i = 0; i < futures.size(); i++) {
                try {
                    // Get Results from the query
                    Future<DerivationResult> pom = futures.get(i);
                    ParallelDeriver.DerivationResult result = pom.get();
                    results.put(input.queries().get(i), result.derivable);
                } catch (ExecutionException e) {
                    // Some unexpected exception (future fail)
                    sharedState.signalAbort();
                    Throwable cause = e.getCause();
                    if (cause instanceof InterruptedException) {
                        throw (InterruptedException) cause;
                    } else if (cause instanceof RuntimeException) {
                        throw (RuntimeException) cause;
                    } else if (cause instanceof Error) {
                        throw (Error) cause;
                    } else {
                        throw new RuntimeException("Unexpected exception during derivation", cause);
                    }
                }
            }
        } catch (InterruptedException e) {
            // main thread interrupted, change the flag signalling that main is interrupted
            sharedState.signalAbort();
            throw e;
        } finally {
            // shutdown all the working threads
            pool.shutdownNow();
        }
        return results;
    }

    /**
     * Represents the result of attempting to derive a statement.
     *
     * @param derivable        whether the statement was successfully derived.
     *                         If true, the statement is derivable.
     *                         If false, the statement is not derivable without using
     *                         in-progress statements in the derivation.
     * @param failedStatements a set of statements that are known to be non-derivable
     *                         if all in-progress statements are non-derivable.
     */
    private record DerivationResult(boolean derivable, Set<Atom> failedStatements) {
    }

    /**
     * All the data that needs to be accessible between all threads
     */
    private static class SharedState {
        private final Program input;
        private final AbstractOracle oracle;

        /**
         * An immutable map for fast access to all rules with a given head predicate.
         */
        private final Map<Predicate, List<Rule>> predicateToRules;

        /**
         * A map of statements for which derivability is determined (derivable
         * or not derivable).
         */
        private final ConcurrentMap<Atom, Boolean> knownStatements = new ConcurrentHashMap<>();

        /**
         * Map allowing to tell working threads about calculated statement.
         */
        private final ConcurrentMap<Atom, Set<Thread>> activeThreads = new ConcurrentHashMap<>();

        // global flag for signalling error / interruption of main thread
        private final AtomicBoolean abort = new AtomicBoolean(false);

        public SharedState(Program input, AbstractOracle oracle) {
            this.input = input;
            this.oracle = oracle;

            // Build the predicateToRules map.
            this.predicateToRules = input.rules().stream().collect(
                    java.util.stream.Collectors.groupingBy(rule -> rule.head().predicate()));
        }


        public void reportResult(Atom atom, boolean result) {
            if (knownStatements.putIfAbsent(atom, result) == null) {
                // Only notify if we're the first to set the result
                notifyAndClearThreads(atom);
            }
        }

        // method to notify all the threads that derivability of atom is now known
        private void notifyAndClearThreads(Atom atom) {
            Set<Thread> computingThreads = activeThreads.remove(atom);
            if (computingThreads != null) {
                for (Thread thread : computingThreads) {
                    if (thread != Thread.currentThread()) {
                        thread.interrupt();
                    }
                }
            }
        }

        public void signalAbort() {
            abort.set(true);
        }

        public boolean isAborted() {
            return abort.get();
        }

        public Program getInput() {
            return input;
        }

        // If thread is computing Atom atom, add it to the map
        public void registerActiveThread(Atom atom, Thread thread) {
            activeThreads.computeIfAbsent(atom, k -> ConcurrentHashMap.newKeySet()).add(thread);
        }

        public void unregisterActiveThread(Atom atom, Thread thread) {
            activeThreads.computeIfPresent(atom, (key, set) -> {
                set.remove(thread);
                return set.isEmpty() ? null : set;
            });
        }

        public Map<Predicate, List<Rule>> getPredicateToRules() {
            return predicateToRules;
        }

        public Map<Atom, Boolean> getKnownStatements() {
            return knownStatements;
        }

        public boolean checkIsKnownStatement(Atom atom) {
            return knownStatements.containsKey(atom);
        }

        public boolean getKnownStatementValue(Atom atom) {
            return knownStatements.get(atom);
        }

        public void setKnownStatementValue(Atom atom, boolean value) {
            knownStatements.put(atom, value);
        }

        public boolean checkIsCalculatable(Predicate predicate) {
            return oracle.isCalculatable(predicate);
        }

        // Try to get derivability of the atom using `oracle.calculate`
        public boolean getCalculatableResult(Atom atom) throws InterruptedException {
            try {
                return oracle.calculate(atom);
            } catch (InterruptedException e) {
                throw new InterruptedException("Thread interrupted while calculatable.");
            }
        }
    }

    /**
     * The main program logic, called by the `DerivationTask`, handles all recursion
     */
    private static class LocalDeriver {
        private final SharedState sharedState;

        /**
         * Set of statements currently being processed (to detect cycles).
         */
        private final Set<Atom> inProgressStatements = new HashSet<>();

        LocalDeriver(SharedState sharedState) {
            this.sharedState = sharedState;
        }

        /**
         * Helper method for DRY and to help with recognition of different interruption types
         */
        private DerivationResult handleInterruption(Atom goal) throws InterruptedException {
            // Check if it is the main program that is interrupted
            if (sharedState.isAborted()) {
                throw new InterruptedException("Derivation aborted");
            }

            // Do we have any ancestors higher in the recursion that are known?
            for (Atom ancestor : inProgressStatements) {
                if (sharedState.checkIsKnownStatement(ancestor)) {
                    // This exception was for an ancestor higher in the recursion
                    throw new InterruptedException("Ancestor resolved");
                }
            }

            // Some other thread calculated goal
            if (sharedState.checkIsKnownStatement(goal)) {
                Thread.interrupted();   // Current goal is the last known statement in recursion
                return new DerivationResult(sharedState.getKnownStatementValue(goal), Set.of());
            }

            // If we get here, it's an interrupt that doesn't apply to current goal or ancestor goals
            // Clear the interrupt and continue with the derivation
            Thread.interrupted();
            return null;
        }

        public DerivationResult deriveStatement(Atom goal) throws InterruptedException {
            // Check interrupted
            if (Thread.interrupted() || sharedState.isAborted()) {
                DerivationResult res = handleInterruption(goal);
                if (res != null) return res;
            }

            // Check if we already know the result for this statement
            if (sharedState.checkIsKnownStatement(goal)) {
                return new DerivationResult(sharedState.getKnownStatementValue(goal), Set.of());
            }

            // Add thread to working threads
            sharedState.registerActiveThread(goal, Thread.currentThread());

            try {
                try {
                    // Double check just in case (after registration)
                    if (sharedState.checkIsKnownStatement(goal)) {
                        return new DerivationResult(sharedState.getKnownStatementValue(goal), Set.of());
                    }

                    // Check if the statement is calculatable.
                    if (sharedState.checkIsCalculatable(goal.predicate())) {
                        boolean result = sharedState.getCalculatableResult(goal);
                        sharedState.reportResult(goal, result);
                        return new DerivationResult(result, Set.of());
                    }

                    // Check for cycles, to avoid infinite loops within this thread
                    if (inProgressStatements.contains(goal)) {
                        // Return false but do not store the result as there might be different path found later
                        return new DerivationResult(false, Set.of(goal));
                    }

                    try {
                        inProgressStatements.add(goal);
                        // try to actually derive the statement using rules;
                        DerivationResult result = deriveNewStatement(goal);

                        if (result.derivable()) {
                            // report derivable goal
                            sharedState.reportResult(goal, true);
                        } else {
                            // report false only if certain that it is truly underivable - there is no other path
                            if (inProgressStatements.isEmpty()) {
                                sharedState.reportResult(goal, false);
                                for (Atom s : result.failedStatements()) {
                                    sharedState.reportResult(s, false);
                                }
                            }
                        }
                        return result;
                    } finally {
                        // Cleanup
                        inProgressStatements.remove(goal);
                    }
                } catch (InterruptedException e) {
                    DerivationResult res = handleInterruption(goal);
                    if (res != null) return res;

                    // false interruption;
                    return deriveStatement(goal);
                }

            } finally {
                sharedState.unregisterActiveThread(goal, Thread.currentThread());
            }
        }


        /**
         * Attempts to derive a "new" statement.
         * Here "new" means that:
         * <ul>
         * <li>the derivability of the statement is not yet known;</li>
         * <li>the statement is not calculatable by the oracle; and</li>
         * <li>the statement was not in-progress when originally requested in deriveStatement()
         *     (but has been added to inProgressStatements since then).</li>
         *
         * @param goal the statement to derive.
         * @return a {@link ParallelDeriver.DerivationResult} representing whether the goal is derivable.
         * @throws InterruptedException if the process is interrupted.
         */
        private DerivationResult deriveNewStatement(Atom goal) throws InterruptedException {
            // Check for interruptions
            if (Thread.interrupted() || sharedState.isAborted()) {
                throw new InterruptedException("Derivation aborted");
            }

            List<Rule> rules = sharedState.predicateToRules.get(goal.predicate());
            if (rules == null)
                return new DerivationResult(false, Set.of(goal));

            Set<Atom> failedStatements = new HashSet<>();
            for (Rule rule : rules) {
                // Check for interruptions
                if (Thread.interrupted() || sharedState.isAborted())
                    throw new InterruptedException("Abort in loop");

                Optional<List<Atom>> partiallyAssignedBody = Unifier.unify(rule, goal);
                if (partiallyAssignedBody.isEmpty())
                    continue;

                List<Variable> variables = Datalog.getVariables(partiallyAssignedBody.get());
                FunctionGenerator<Variable, Constant> iterator = new FunctionGenerator<>(variables,
                        sharedState.getInput().constants());
                for (Map<Variable, Constant> assignment : iterator) {
                    // Check for interruptions
                    if (Thread.interrupted() || sharedState.isAborted()) {
                        throw new InterruptedException("Derivation aborted in assignment loop");
                    }

                    List<Atom> assignedBody = Unifier.applyAssignment(partiallyAssignedBody.get(),
                            assignment);
                    DerivationResult result = deriveBody(assignedBody);
                    if (result.derivable)
                        return new DerivationResult(true, Set.of());
                    failedStatements.addAll(result.failedStatements);
                }
            }
            failedStatements.add(goal);
            return new DerivationResult(false, failedStatements);
        }

        /**
         * Derive all statements in an assigned body.
         * <p>
         * Returns failure as soon as any statement in the body fails (i.e. is
         * found to not be derivable without using inProgressStatements in the
         * derivation). Returns success otherwise.
         *
         * @param body a list of statements forming the body of a rule.
         * @return a {@link ParallelDeriver.DerivationResult} indicating success or failure.
         * @throws InterruptedException if the derivation process is interrupted.
         */
        private DerivationResult deriveBody(List<Atom> body) throws InterruptedException {
            for (Atom statement : body) {
                // Check for interruptions
                if (Thread.interrupted() || sharedState.isAborted())
                    throw new InterruptedException("Derivation aborted in loop");
                DerivationResult result = deriveStatement(statement);
                if (!result.derivable) {
                    return new DerivationResult(false, result.failedStatements);
                }
            }
            return new DerivationResult(true, Set.of());
        }
    }

    /**
     * Task class - what is happening in every thread.
     */
    private static class DeriverTask implements Callable<DerivationResult> {
        private final SharedState sharedState;
        private final Atom query;

        public DeriverTask(SharedState sharedState, Atom query) {
            this.sharedState = sharedState;
            this.query = query;
        }

        @Override
        public DerivationResult call() throws InterruptedException {
            if (sharedState.isAborted()) {
                throw new InterruptedException("Task started after abort.");
            }
            LocalDeriver deriver = new LocalDeriver(sharedState);
            return deriver.deriveStatement(query);
        }
    }
}