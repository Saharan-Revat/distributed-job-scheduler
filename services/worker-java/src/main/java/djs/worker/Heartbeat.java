package djs.worker;

/** Tells the dispatcher this worker is alive. Only recovery speed depends on it. */
interface Heartbeat {
  void beat();

  /** Jobs that did not finish in time are then recovered at once, not after the lease. */
  void remove();
}
