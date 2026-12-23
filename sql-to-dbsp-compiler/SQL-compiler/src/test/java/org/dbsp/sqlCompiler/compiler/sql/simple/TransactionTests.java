package org.dbsp.sqlCompiler.compiler.sql.simple;

import org.dbsp.sqlCompiler.CompilerMain;
import org.dbsp.sqlCompiler.compiler.errors.CompilerMessages;
import org.dbsp.sqlCompiler.compiler.sql.tools.BaseSQLTests;
import org.junit.Assert;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.sql.SQLException;

/** Tests that run several steps in one transaction */
public class TransactionTests extends BaseSQLTests {
    /** Compile a program and run a Rust test on the circuit.
     * @param sql   SQL program.
     * @param rust  Rust code of the test; it uses the input and output handles of the circuit. */
    void runWithHandles(String sql, String rust) throws IOException, InterruptedException, SQLException {
        assumeRustBackend();
        File file = createInputScript(sql);
        CompilerMessages messages = CompilerMain.execute("-i", "--handles", "-o", TEST_FILE_PATH, file.getPath());
        Assert.assertEquals(messages.toString(), 0, messages.exitCode);
        Files.writeString(Path.of(TEST_FILE_PATH), rust, StandardOpenOption.APPEND);
        compileAndTestRust(true);
    }

    /** The row 0 is not in the result of any INTERSECT, so no view divides by 0.
     * In 'computed' the row 0 and its retraction start in different workers, and other rows
     * precede them, so they are in different chunks.
     * The views have the same rows: 5 - i maps the rows of each table to the same rows.
     * Validated on Postgres */
    @Test
    public void issue8489() throws IOException, InterruptedException, SQLException {
        this.runWithHandles("""
                CREATE TABLE t0(i INT);
                CREATE TABLE t1(i INT);
                CREATE VIEW multiset AS SELECT 10 / i AS q
                FROM (SELECT i FROM t0 INTERSECT ALL SELECT i FROM t1);
                CREATE VIEW computed AS SELECT 10 / i AS q
                FROM (SELECT 5 - i AS i FROM t0 INTERSECT ALL SELECT 5 - i FROM t1);
                CREATE VIEW dist AS SELECT 10 / i AS q
                FROM (SELECT i FROM t0 INTERSECT SELECT i FROM t1);""", """
                #[test]
                fn issue8489() {
                    for workers in 1..=4 {
                        // Chunks of one row: the commit has many steps
                        let config = CircuitConfig::with_workers(workers).with_splitter_chunk_size_records(1);
                        let (mut circuit, (t0, t1, multiset, computed, dist, _errors)) = circuit(config).unwrap();
                        circuit.start_transaction().unwrap();
                        for i in -10..=15 {
                            t0.push(Tup1::new(Some(i)), 1);
                        }
                        circuit.step().unwrap();
                        for i in -10..=15 {
                            if i != 0 && i != 5 {
                                t1.push(Tup1::new(Some(i)), 1);
                            }
                        }
                        circuit.step().unwrap();
                        circuit.commit_transaction().unwrap();
                        let expected = zset! {
                            Tup1::new(Some(-10)) => 1,
                            Tup1::new(Some(-5)) => 1,
                            Tup1::new(Some(-3)) => 1,
                            Tup1::new(Some(-2)) => 2,
                            Tup1::new(Some(-1)) => 5,
                            Tup1::new(Some(0)) => 5,
                            Tup1::new(Some(1)) => 5,
                            Tup1::new(Some(2)) => 1,
                            Tup1::new(Some(3)) => 1,
                            Tup1::new(Some(5)) => 1,
                            Tup1::new(Some(10)) => 1,
                        };
                        for view in [multiset, computed, dist] {
                            assert_eq!(view.concat().consolidate(), expected);
                        }
                    }
                }
                """);
    }

    /** EXCEPT removes the row 0 in a later step than the step that inserts it, so no view divides by 0.
     * Validated on Postgres */
    @Test
    public void exceptAcrossSteps() throws IOException, InterruptedException, SQLException {
        this.runWithHandles("""
                CREATE TABLE t0(i INT);
                CREATE TABLE t1(i INT);
                CREATE VIEW dist AS SELECT 10 / i AS q FROM (SELECT i FROM t0 EXCEPT SELECT i FROM t1);
                CREATE VIEW multiset AS SELECT 10 / i AS q FROM (SELECT i FROM t0 EXCEPT ALL SELECT i FROM t1);""", """
                #[test]
                fn except_across_steps() {
                    for workers in 1..=4 {
                        // Chunks of one row: the commit has many steps
                        let config = CircuitConfig::with_workers(workers).with_splitter_chunk_size_records(1);
                        let (mut circuit, (t0, t1, dist, multiset, _errors)) = circuit(config).unwrap();
                        circuit.start_transaction().unwrap();
                        for i in -2..=2 {
                            t0.push(Tup1::new(Some(i)), 1);
                        }
                        circuit.step().unwrap();
                        t1.push(Tup1::new(Some(0)), 1);
                        circuit.step().unwrap();
                        circuit.commit_transaction().unwrap();
                        let expected = zset! {
                            Tup1::new(Some(-10)) => 1,
                            Tup1::new(Some(-5)) => 1,
                            Tup1::new(Some(5)) => 1,
                            Tup1::new(Some(10)) => 1,
                        };
                        for view in [dist, multiset] {
                            assert_eq!(view.concat().consolidate(), expected);
                        }
                    }
                }
                """);
    }

    /** OFFSET and the filter on NOW() subtract the rows that they remove.  They remove the row 0,
     * so no view divides by 0.  Validated on Postgres, with a constant for NOW() */
    @Test
    public void subtractedRows() throws IOException, InterruptedException, SQLException {
        this.runWithHandles("""
                CREATE TABLE t(i INT);
                CREATE TABLE e(ts TIMESTAMP, i INT);
                CREATE VIEW offs AS SELECT 10 / i AS q FROM (SELECT i FROM t ORDER BY i OFFSET 1);
                CREATE VIEW past AS SELECT 10 / i AS q FROM e WHERE ts <= NOW();""", """
                fn config(workers: usize) -> CircuitConfig {
                    // Chunks of one row: the commit has many steps
                    CircuitConfig::with_workers(workers).with_splitter_chunk_size_records(1)
                }

                #[test]
                fn offset() {
                    for workers in 1..=4 {
                        let (mut circuit, (_now, t, _e, offs, _past, _errors)) = circuit(config(workers)).unwrap();
                        circuit.start_transaction().unwrap();
                        for i in 0..=5 {
                            t.push(Tup1::new(Some(i)), 1);
                        }
                        circuit.step().unwrap();
                        circuit.commit_transaction().unwrap();
                        assert_eq!(offs.concat().consolidate(), zset! {
                            Tup1::new(Some(10)) => 1,
                            Tup1::new(Some(5)) => 1,
                            Tup1::new(Some(3)) => 1,
                            Tup1::new(Some(2)) => 2,
                        });
                    }
                }

                #[test]
                fn past() {
                    for workers in 1..=4 {
                        let (mut circuit, (now, _t, e, _offs, past, _errors)) = circuit(config(workers)).unwrap();
                        circuit.start_transaction().unwrap();
                        now.push(Tup1::new(Timestamp::from_microseconds(100)), 1);
                        for i in -5..=5 {
                            // Only the row with i = 0 is in the future
                            let ts = if i == 0 { 200 } else { 50 };
                            e.push(Tup2::new(Some(Timestamp::from_microseconds(ts)), Some(i)), 1);
                        }
                        circuit.step().unwrap();
                        circuit.commit_transaction().unwrap();
                        assert_eq!(past.concat().consolidate(), zset! {
                            Tup1::new(Some(-10)) => 1,
                            Tup1::new(Some(-5)) => 1,
                            Tup1::new(Some(-3)) => 1,
                            Tup1::new(Some(-2)) => 2,
                            Tup1::new(Some(2)) => 2,
                            Tup1::new(Some(3)) => 1,
                            Tup1::new(Some(5)) => 1,
                            Tup1::new(Some(10)) => 1,
                        });
                    }
                }
                """);
    }
}
