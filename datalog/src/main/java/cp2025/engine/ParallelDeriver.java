package cp2025.engine;

import java.util.*;
import java.util.concurrent.*;
import java.lang.Thread;

import cp2025.engine.Datalog.*;


public class ParallelDeriver implements AbstractDeriver {
    private final int numWorkers;
	private static final boolean DEBUG = false;
    public ParallelDeriver(int numWorkers) { this.numWorkers = numWorkers; }


	@Override
    public Map<Atom, Boolean> derive(Program input, AbstractOracle oracle)
            throws InterruptedException {
        State state = new State(input, oracle);
        Map<Atom, Boolean> results = state.deriveQueries();
        return results;
    }


	private class State{
		
		private boolean shutdown = false;
		
		private Program input;
		private final AbstractOracle oracle;
		private String global_log = "";
		/**
		 * An immutable map for fast access to all rules with a given head predicate.
		 */
		private Map<Predicate, List<Rule>> predicateToRules;

		/**
		 * A map of statements for which derivability is determined (derivable
		 * or not derivable).
		 */
		private final Map<Atom, Boolean> knownStatements = new ConcurrentHashMap<>();


		private Map<Atom, Set<Thread>> threadsInProgress = new ConcurrentHashMap<>();
							
		private State(Program input, AbstractOracle oracle){
			this.predicateToRules = input.rules().stream().collect(
						java.util.stream.Collectors.groupingBy(rule -> rule.head().predicate()));
			this.input = input;
			this.oracle = oracle;
		}
			
		private void global_log(String s){
			global_log += s + "\n";
		}
		
		private Set<Thread> getThreadsSet(Atom goal) {
			return threadsInProgress.computeIfAbsent(goal,
				k -> Collections.synchronizedSet(new HashSet<>()));
		}
		
		private Map<Atom, Boolean> deriveQueries()
				throws InterruptedException {
			
			ExecutorService pool = Executors.newFixedThreadPool(numWorkers);
			try{
				
				List<Callable<Map.Entry<Atom, Boolean>>> tasks = new ArrayList<>();
				for(Atom query : input.queries()){
					tasks.add(new ThreadDeriver(query));
				}
				
				Map<Atom, Boolean> results = new HashMap<>();
				List<Future<Map.Entry<Atom, Boolean>>> future_results = pool.invokeAll(tasks);
				for(Future<Map.Entry<Atom, Boolean>> future : future_results){
					Map.Entry<Atom, Boolean> entry = future.get();
					results.put(entry.getKey(), entry.getValue());
				}
			if(DEBUG){
				for(Map.Entry<Atom, Boolean> e : results.entrySet()){
					System.out.println(e.getKey().toString() + (e.getValue() ? " is derivable" : " is not derivable"));
				}
			}
				return results;
			}catch(InterruptedException | ExecutionException e){
				shutdown = true;
				pool.shutdownNow();
				System.out.println(input.toString());
				System.out.println(e.getMessage());
				e.printStackTrace();
				throw new InterruptedException("Main interrupted!");
			}finally{
				/*for(Map.Entry<Atom, Set<Thread>> e : threadsInProgress.entrySet()){
					System.out.print(e.getKey().toString() + " is being derived by: ");
					for(Thread t : e.getValue()){
						System.out.print(t.getName() + ", ");
					}
					System.out.println("\n");
				}
				System.out.print("Known: ");
				for(Map.Entry<Atom, Boolean> e : knownStatements.entrySet()){
					System.out.println(e.getKey().toString() + ": " + e.getValue().toString());
				}
				System.out.println("\n");*/
				if(DEBUG){
					System.out.println("GLOBAL: ");
					System.out.print(global_log);
					System.out.println("\n==================\n==================\n==================\n");
				}
				if(!pool.isShutdown()) pool.shutdown();
			}
		}
		
		
		

		/**
		 * A class that maintains the internal state of the derivation process.
		 *
		 * <p>{@code SimpleDeriverState} encapsulates all data needed for the
		 * recursive derivation of statements within a single {@link SimpleDeriver}
		 * run, including:</p>
		 * <ul>
		 *     <li>the original {@link Datalog.Program} and {@link AbstractOracle},</li>
		 *     <li>a cache of statements for which derivability is determined,</li>
		 *     <li>a mapping from predicate symbols to applicable rules,</li>
		 *     <li>a set of currently active (in-progress) derivations to detect cycles.</li>
		 * </ul>
		 *
		 * <p>The class is not thread-safe and is designed to be used within
		 * a single-threaded derivation context.</p>
		 */
		private class ThreadDeriver implements Callable<Map.Entry<Atom, Boolean>>{
			private final Atom query;
			private String log = "";
			/**
			 * Set of statements currently being processed (to detect cycles).
			 */
			private final Set<Atom> inProgressStatements = new HashSet<>();

			/**
			 * Creates a new thread for the derivation of a specific Datalog atom.
			 *
			 * @param input the Datalog atom being processed.
			 * @param oracle the oracle used for calculatable predicates.
			 */
			public ThreadDeriver(Atom query) {
				this.query = query;
			}
			
			@Override
			public Map.Entry<Atom, Boolean> call() throws InterruptedException{
				try{
				return new AbstractMap.SimpleEntry<>(query, deriveStatement(query).derivable);
				}catch(InterruptedException e){
					//System.out.println("[BAD ERROR] call got interrupted to shutdown at " + query.toString());
					throw e;
				}finally{
				if(DEBUG){
				synchronized(System.out){
					System.out.print(log);
					System.out.println("\n==========\n");
				}
				}
				}
			}

			private void log(String s){
				log += s + "\n";
			}
			

			/**
			 * Represents the result of attempting to derive a statement.
			 *
			 * @param derivable whether the statement was successfully derived.
			 *  If true, the statement is derivable.
			 *  If false, the statement is not derivable without using
			 *  in-progress statements in the derivation.
			 * @param failedStatements a set of statements that are known to be non-derivable
			 *                         if all in-progress statements are non-derivable.
			 */
			private record DerivationResult(boolean derivable, Set<Atom> failedStatements) {}

			
			private boolean continueInterrupts(){
				for(Atom statement : inProgressStatements){
					if(knownStatements.containsKey(statement)) return true;
				}
				return false;
			}
			
			
			private void removeThreadsInProgress(Atom goal) throws InterruptedException{
				Set<Thread> set = getThreadsSet(goal);
				synchronized(set){
					if(Thread.interrupted() || shutdown) throw new InterruptedException("Interrupt myself: " + Thread.currentThread().getName());
					global_log("removing TIP for " + goal.toString() + " by " + Thread.currentThread().getName());
					set.remove(Thread.currentThread());
					global_log("removing thread " + Thread.currentThread().getName() + " calculating " + goal.toString());
					// interrupt all other threads that are calculating our goal
					for(Thread t : set){
						global_log("interrupting thread " + t.getName() + " calculating " + goal.toString());
						t.interrupt();
					}
					set.clear();
					global_log("cleared " + goal.toString() + " list");
				}
			}
			
			
			/**
			 * Determines whether the given goal statement can be derived (from the
			 * current program and using the current oracle) in a way that avoids
			 * using statements that are in-progress at the moment of calling.
			 *
			 * @param goal the statement to derive.
			 * @return a {@link DerivationResult}, see {@link DerivationResult}.
			 * @throws InterruptedException if the derivation process is
			 *         interrupted.
			 */
			public DerivationResult deriveStatement(Atom goal) throws InterruptedException {
				try{
					if(Thread.interrupted() || shutdown) throw new InterruptedException();
					log("deriveStatement on " + goal.toString());
					
					// Check if we already know the result for this statement.
					if (knownStatements.containsKey(goal))
						return new DerivationResult(knownStatements.get(goal), Set.of());

					// Check if the statement is calculatable.
					if (oracle.isCalculatable(goal.predicate())) {
						log("calculate using oracle");
						threadsInProgress.computeIfAbsent(goal, k -> Collections.synchronizedSet(new HashSet<>())).add(Thread.currentThread());
						boolean result = oracle.calculate(goal);
						knownStatements.put(goal, result);
						removeThreadsInProgress(goal);
						return new DerivationResult(result, Set.of());
					}

					// Check for cycles, to avoid infinite loops.
					if (inProgressStatements.contains(goal)) {
						log("found a loop");
						// Return false but do not store the result (we may find a different derivation later).
						return new DerivationResult(false, Set.of(goal));
					}
					
					inProgressStatements.add(goal);
					log("add " + goal.toString() + " to inProgress");
					threadsInProgress.computeIfAbsent(goal, k -> Collections.synchronizedSet(new HashSet<>())).add(Thread.currentThread());
					global_log("add " + goal.toString() + " to TIP as " + Thread.currentThread().getName());
					
					// Try to actually derive the statement using rules.
					DerivationResult result = deriveNewStatement(goal);
					log("derived " + goal.toString() + ", result: " + result.derivable);
					
					inProgressStatements.remove(goal);
					log("remove " + goal.toString() + " from inProgress");
					
					if (result.derivable) {
						knownStatements.put(goal, true);
						global_log("put " + goal.toString() + " into Known with value TRUE");
						removeThreadsInProgress(goal);
					} else {
						// We can only deduce non-derivability when there are no in-progress statements
						// (at the top of the recursion).
						if (inProgressStatements.isEmpty()){
							for (Atom s : result.failedStatements){
								knownStatements.put(s, false);
								global_log("put " + s.toString() + " into Known with value FALSE");
								removeThreadsInProgress(s);
							}
						}else{
							Set<Thread> set = getThreadsSet(goal);
							synchronized(set){
								if(Thread.interrupted() || shutdown) throw new InterruptedException();
								// interrupt all other threads that are calculating our goal
								global_log("removing SINGLE for " + goal.toString() + " by " + Thread.currentThread().getName());
								set.remove(Thread.currentThread());
								global_log("removing thread " + Thread.currentThread().getName() + " calculating " + goal.toString());
							}
						}
					}
					
					//if(Thread.currentThread().isInterrupted()) throw new InterruptedException();
					
					return result;
					
				}catch(InterruptedException inte){
					if(shutdown){
						//System.out.println("DS got interrupted to shutdown at " + goal.toString());
						Thread.currentThread().interrupt();
						return new DerivationResult(false, Set.of(goal));
					}
					log("got interrupted at " + goal.toString() + ", thread: " + Thread.currentThread().getName());
					log("in progress:");
					for(Atom a : inProgressStatements){
						log(a.toString());
					}
					log("finish in progress");
					// someone else calculated our statement and they interrupted us
					// but we have to continue going up until there are no known statements
					// so that we go back to the point where we can't use someone else's result
					inProgressStatements.remove(goal);
					log("removed " + goal.toString() + " from inProgress");
					if(continueInterrupts()){
						log("propagating, removing " + Thread.currentThread().getName() + " from list of " + goal.toString());
						Set<Thread> set = getThreadsSet(goal);
						synchronized(set){
							set.remove(Thread.currentThread());
						}
						throw inte;
					}
					if(knownStatements.containsKey(goal)){
						log("earliest calculated: " + goal.toString() + ", reached it with result " + knownStatements.get(goal).toString());
						return new DerivationResult(knownStatements.get(goal), Set.of());
					}else{
						// No one computed it and we are not propagating interrupts -> retry.
						log("interrupted but no known result for " + goal.toString() + " — retrying derivation");
						// remove ourselves from the threads list safely
						Set<Thread> set = getThreadsSet(goal);
						synchronized(set){
							set.remove(Thread.currentThread());
						}
						// clear the interrupted status and retry once
						Thread.interrupted(); // clear interrupt flag
						return deriveStatement(goal); // try again (will re-add inProgress etc)
					}
						
						
						//else return deriveStatement(goal);
						//getThreadsSet(goal).remove(Thread.currentThread());
						//if(getThreadsSet(goal).isEmpty()) threadsInProgress.remove(goal);
					//}catch(NullPointerException npe){*/
						//System.out.println("NPE!! " + Thread.currentThread().getName() + ", deriving " + goal.toString());
					/*synchronized(System.out){
						//inte.printStackTrace();
						log(inte.getMessage());
						for(Map.Entry<Atom, Set<Thread>> e : threadsInProgress.entrySet()){
							log(e.getKey().toString() + " is being derived by:");
							for(Thread t : e.getValue()){
								log(t.getName() + ",");
							}
						}
						log("Known: ");
						for(Map.Entry<Atom, Boolean> e : knownStatements.entrySet()){
							log(e.getKey().toString() + ": " + e.getValue().toString());
						}
					}
						throw new RuntimeException("CRITICAL ERROR!!");
					}*/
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
			 * @return a {@link DerivationResult} representing whether the goal is derivable.
			 * @throws InterruptedException if the process is interrupted.
			 */
			private DerivationResult deriveNewStatement(Atom goal) throws InterruptedException, NullPointerException {
			//try{
				List<Rule> rules = predicateToRules.get(goal.predicate());
				if (rules == null)
					return new DerivationResult(false, Set.of(goal));

				Set<Atom> failedStatements = new HashSet<>();

				for (Rule rule : rules) {
					Optional<List<Atom>> partiallyAssignedBody = Unifier.unify(rule, goal);
					if (partiallyAssignedBody.isEmpty())
						continue;

					List<Variable> variables = Datalog.getVariables(partiallyAssignedBody.get());
					FunctionGenerator<Variable, Constant> iterator = new FunctionGenerator<>(variables,
							input.constants());
					for (Map<Variable, Constant> assignment : iterator) {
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
			/*}catch(NullPointerException e){
				System.out.println("NPE!! " + Thread.currentThread().getName() + ", deriving new: " + goal.toString());
				System.out.println(e.getMessage());
				throw e;
			}catch (Exception e) {
				e.printStackTrace();
				throw e;
			}*/
			}

			/**
			 * Derive all statements in an assigned body.
			 *
			 * Returns failure as soon as any statement in the body fails (i.e. is
			 * found to not be derivable without using inProgressStatements in the
			 * derivation). Returns success otherwise.
			 *
			 * @param body a list of statements forming the body of a rule.
			 * @return a {@link DerivationResult} indicating success or failure.
			 * @throws InterruptedException if the derivation process is interrupted.
			 */
			private DerivationResult deriveBody(List<Atom> body) throws InterruptedException, NullPointerException {
			//try{
				for (Atom statement : body) {
					DerivationResult result = deriveStatement(statement);
					if (!result.derivable)
						return new DerivationResult(false, result.failedStatements);
				}
				return new DerivationResult(true, Set.of());
			/*}catch(NullPointerException e){
				System.out.println("NPE!! " + Thread.currentThread().getName() + ", deriving body");
				for(Atom a : body) System.out.println(a.toString());
				System.out.println(e.getMessage());
				throw e;
			}catch (Exception e) {
				e.printStackTrace();
				throw e;
			}*/
			}
		}
		
	}	
	
}