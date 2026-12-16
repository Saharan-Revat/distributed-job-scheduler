package djs.worker;

/** Something a job did, written in the same statement that completes it. */
record Effect(String name, long amount) {}
