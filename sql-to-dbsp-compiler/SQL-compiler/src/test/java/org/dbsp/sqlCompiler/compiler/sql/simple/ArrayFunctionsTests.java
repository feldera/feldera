package org.dbsp.sqlCompiler.compiler.sql.simple;

import org.dbsp.sqlCompiler.compiler.sql.tools.SqlIoTest;
import org.dbsp.sqlCompiler.compiler.visitors.inner.InnerVisitor;
import org.dbsp.sqlCompiler.ir.expression.DBSPApplyExpression;
import org.junit.Assert;
import org.junit.Test;

import java.util.stream.Collectors;
import java.util.Map;
import java.util.stream.IntStream;

public class ArrayFunctionsTests extends SqlIoTest {
    @Test
    public void testArrayAppend() {
        this.qst("""
                SELECT array_append(ARRAY [1, 2], null::int);
                 array_append
                --------------
                 {1, 2, NULL}
                (1 row)

                SELECT array_append(ARRAY [1, 2], 3);
                 array_append
                --------------
                 {1, 2, 3}
                (1 row)

                SELECT array_append(ARRAY [1, 2], 3.5);
                 array_append
                --------------
                 {1, 2, 3.5}
                (1 row)

                SELECT array_append(ARRAY [NULL], 1);
                 array_append
                --------------
                 {NULL, 1}
                (1 row)
                """
        );
    }

    @Test
    public void testArrayConcat() {
        this.statementsFailingInCompilation("CREATE VIEW V AS SELECT array_concat()",
                "Invalid number of arguments to function");
        this.qst("""
                SELECT array_concat(array[1, 2], array[2, 3]);
                 r
                ---
                 {1, 2, 2, 3}
                (1 row)
                
                SELECT array_concat(array[1, 2], array[2, null]);
                 r
                ---
                 {1, 2, 2, NULL}
                (1 row)
               
                SELECT array_concat(array['hello', 'world'], array['!'], array[cast(null as char)]);
                 r
                ---
                 { hello, world, !,NULL}
                (1 row)
               
                SELECT array_concat(cast(null as integer array), array[1]);
                 r
                ---
                NULL
                (1 row)""");
    }

    @Test
    public void testArrayExcept() {
        this.qst("""
                SELECT array_except(array[2, 3, 3], array[2]);
                 r
                ---
                 { 3 }
                (1 row)
                
                SELECT array_except(array[2], array[2, 3]);
                 r
                ---
                 {}
                (1 row)
                
                SELECT array_except(array[2, null, 3, 3], array[1, 2, null]);
                 r
                ---
                 {3}
                (1 row)
                
                SELECT array_except(cast(null as integer array), array[1]);
                 r
                ---
                NULL
                (1 row)
                
                SELECT array_except(array[1], cast(null as integer array));
                 r
                ---
                NULL
                (1 row)
                
                SELECT array_except(cast(null as integer array), cast(null as integer array));
                 r
                ---
                NULL
                (1 row)""");
    }
    
    @Test
    public void testArrayUnion() {
        this.qst("""
                select array_union(array[2, 3, 3], array[3]);
                 r
                ---
                 {2,3}
                (1 row)
                
                select array_union(array[2, null, 2], array[1, 2, null]);
                 r
                ---
                {NULL,1,2}
                (1 row)
                
                select array_union(cast(null as integer array), array[1]);
                 r
                ---
                NULL
                (1 row)
                
                select array_union(array[1], cast(null as integer array));
                 r
                ---
                NULL
                (1 row)
               
                select array_union(cast(null as integer array), cast(null as integer array));
                 r
                ---
                NULL
                (1 row)""");
    }

    @Test
    public void testArrayRepeat() {
        this.qst("""
                SELECT array_repeat(3, 3);
                 array_repeat
                --------------
                 {3,3,3}
                (1 row)

                SELECT array_repeat(2.1, 3);
                 array_repeat
                --------------
                 {2.1, 2.1, 2.1}
                (1 row)

                SELECT array_repeat(3, -1);
                 array_repeat
                --------------
                 {}
                (1 row)

                SELECT array_repeat(null, -1);
                 array_repeat
                --------------
                 {}
                (1 row)

                SELECT array_repeat(null, 3);
                 array_repeat
                --------------
                 {null,null,null}
                (1 row)
                """
        );
    }

    @Test
    public void testArrayRepeat2() {
        this.qst("""
                SELECT array_repeat(123, null);
                 array_repeat
                --------------
                 NULL
                (1 row)
                """
        );
    }

    @Test
    public void testArrayRepeat3() {
        this.qst("""
                SELECT array_repeat('a', 6);
                 array_repeat
                --------------
                 { a, a, a, a, a, a}
                (1 row)
                """
        );
    }

    @Test
    public void testArrayPosition() {
        this.qst("""
                SELECT array_position(ARRAY [2, 4, 6, 8, null], null);
                 array_position
                ----------------
                 5
                (1 row)

                SELECT array_position(ARRAY [2, 4, 6, 8, null], 4);
                 array_position
                ----------------
                 2
                (1 row)

                SELECT array_position(ARRAY [2, 4, 6, 8], 4);
                 array_position
                ----------------
                 2
                (1 row)

                SELECT array_position(ARRAY [2, 4, 6, 8, null], 3);
                 array_position
                ----------------
                 0
                (1 row)

                SELECT array_position(ARRAY [2, 4, 6, 8], 3);
                 array_position
                ----------------
                 0
                (1 row)

                SELECT array_position(ARRAY [2, 4, 6, 8], null);
                 array_position
                ----------------
                 0
                (1 row)

                SELECT array_position(ARRAY [null], 1);
                 array_position
                ----------------
                 0
                (1 row)
                
                SELECT array_position(CAST(null AS INT ARRAY), 1);
                 array_position
                ----------------
                 null
                (1 row)
                """
        );
    }


    @Test
    public void testArrayContains() {
        this.qst("""
            SELECT array_contains(ARRAY [2, 4, 6, 8, null], 4);
             array_contains
            ---------------
             true
            (1 row)

            SELECT array_contains(ARRAY [2, 4, 6, 8], 4);
             array_contains
            ---------------
             true
            (1 row)

            SELECT array_contains(ARRAY [2, 4, 6, 8, null], 3);
             array_contains
            ---------------
             false
            (1 row)

            SELECT array_contains(ARRAY [2, 4, 6, 8], 3);
             array_contains
            ---------------
             false
            (1 row)

            SELECT array_contains(ARRAY [2, 4, 6, 8], null);
             array_contains
            ---------------
             false
            (1 row)

            SELECT array_contains(ARRAY [null, 2, 2, 6, 6, 8, 2], null);
             array_contains
            ----------------
             true
            (1 row)
            """
        );
    }

    @Test
    public void constantArrayContains() {
        // Arrays at and above the size limit of ConstantArrayContains
        String evens = IntStream.range(0, 256)
                .mapToObj(i -> Integer.toString(2 * i))
                .collect(Collectors.joining(", "));
        String letters = IntStream.range(0, 16)
                .mapToObj(i -> "'" + (char) ('a' + i) + "'")
                .collect(Collectors.joining(", "));
        // -0.0 equals the needle 0.0
        String doubles = "-0.0E0, " + IntStream.range(0, 15)
                .mapToObj(i -> (1.5 * i - 10) + "E0")
                .collect(Collectors.joining(", "));
        // Rows with equal first fields.  The rows have the type of the needle: a cast would hide
        // the constant array from ConstantArrayContains.
        String rows = IntStream.range(0, 14)
                .mapToObj(i -> "ROW(" + i + ", CAST('" + (char) ('a' + i) + "' AS VARCHAR))")
                .collect(Collectors.joining(", ")) +
                ", ROW(2, CAST('a' AS VARCHAR)), ROW(2, CAST('z' AS VARCHAR))";
        // Arrays of different lengths, prefixes of each other, and an array of NULLs
        String arrays = IntStream.range(0, 13)
                .mapToObj(i -> "ARRAY[" + (2 * i) + ", " + (2 * i + 1) + "]")
                .collect(Collectors.joining(", ")) + ", ARRAY[2], ARRAY[2, 3, 4], ARRAY[NULL, NULL]";
        var ccs = this.getCCS("CREATE FUNCTION evens() RETURNS BIGINT ARRAY AS (CASE WHEN TRUE THEN " +
                "CAST(ARRAY[" + evens + "] AS BIGINT ARRAY) ELSE CAST(NULL AS BIGINT ARRAY) END);\n" +
                "CREATE TABLE T(id INT NOT NULL, x INT, s VARCHAR, d DOUBLE);\n" +
                "CREATE VIEW V AS SELECT id,\n" +
                "ARRAY_CONTAINS(ARRAY[" + letters + ", 'a'], s) AS sn,\n" +
                "ARRAY_CONTAINS(ARRAY[" + letters + ", NULL], s) AS sw,\n" +
                "ARRAY_CONTAINS(CAST(ARRAY[" + evens + "] AS BIGINT ARRAY), x) AS xn,\n" +
                "ARRAY_CONTAINS(evens(), x) AS fn,\n" +
                "CARDINALITY(ARRAY_FILTER(ARRAY[x, x + 1, NULL], u -> ARRAY_CONTAINS(evens(), CAST(u AS BIGINT)))) AS c,\n" +
                "ARRAY_CONTAINS(ARRAY[" + doubles + "], d) AS dn,\n" +
                "ARRAY_CONTAINS(ARRAY[" + rows + "], ROW(COALESCE(x, -1), COALESCE(s, ''))) AS rn,\n" +
                "ARRAY_CONTAINS(ARRAY[" + arrays + "], ARRAY[x, x + 1]) AS an\n" +
                "FROM T;");
        int[] searches = new int[1];
        int[] scans = new int[1];
        InnerVisitor counter = new InnerVisitor(ccs.compiler) {
            @Override
            public void postorder(DBSPApplyExpression expression) {
                String name = expression.getFunctionName();
                if (name == null)
                    return;
                if (name.startsWith("array_contains_sorted"))
                    searches[0]++;
                else if (name.startsWith("array_contains"))
                    scans[0]++;
            }
        };
        ccs.visit(counter.getCircuitVisitor(false));
        Assert.assertEquals(8, searches[0]);
        Assert.assertEquals(0, scans[0]);
        // Rows 1, 2 and 4, and the columns rn and an of row 3, validated on DuckDB 2.0
        // (list_contains, evens() as a macro).  The other columns of row 3 have a NULL needle:
        // DuckDB returns NULL, and the expected values follow testArrayContains.
        // With ConstantArrayContains disabled, the array scan gives the same rows.
        ccs.stepWeightOne("INSERT INTO T VALUES (1, 2, 'a', 0.0), (2, 3, 'q', -8.5), (3, NULL, NULL, NULL), (4, 600, 'p', 3.0);", """
                 id | sn    | sw    | xn    | fn    | c | dn    | rn    | an
                -----------------------------------------------------------------
                 1  | true  | true  | true  | true  | 1 | true  | true  | true
                 2  | false | false | false | false | 1 | true  | false | false
                 3  | false | true  | false | false | 0 | false | false | true
                 4  | true  | true  | false | false | 0 | false | false | false""");
    }

    @Test
    public void testArrayPositionDiffTypes() {
        this.qst("""
                SELECT array_position(ARRAY [1, 2, 3, 4], 1e0);
                 result
                --------
                 1
                (1 row)
                
                SELECT array_position(ARRAY [1.0, 2.0, 3.0, 4.0], 1e0);
                 result
                --------
                 1
                (1 row)
                
                SELECT array_position(ARRAY [1.0, 2.0, 3.0, 4.0], 0e0);
                 result
                --------
                 0
                (1 row)""");
    }

    @Test
    public void testArrayContainsDiffTypes() {
        this.qst("""
                SELECT array_contains(ARRAY [1, 2, 3, 4], 1e0);
                 result
                --------
                 true
                (1 row)
                
                SELECT array_contains(ARRAY [1.0, 2.0, 3.0, 4.0], 1e0);
                 result
                --------
                 true
                (1 row)
                
                SELECT array_contains(ARRAY [1.0, 2.0, 3.0, 4.0], 0e0);
                 result
                --------
                 false
                (1 row)""");
    }

    @Test
    public void testArrayRemoveDiffTypes() {
        this.qst("""
                SELECT array_remove(ARRAY [1, 2, 3, 4], 1e0);
                 result
                --------
                 {2,3,4}
                (1 row)
                
                SELECT array_remove(ARRAY [1.0, 2.0, 3.0, 4.0], 1e0);
                 result
                --------
                 {2,3,4}
                (1 row)
                
                SELECT array_remove(ARRAY [1.0, 2.0, 3.0, 4.0], 0e0);
                 result
                --------
                 {1,2,3,4}
                (1 row)""");
    }

    @Test
    public void testArrayRemove() {
        this.qst("""
                SELECT array_remove(ARRAY [2, 2, 6, 6, 8, 2], 2);
                 array_remove
                --------------
                 {6, 6, 8}
                (1 row)

                SELECT array_remove(ARRAY [1, 2, 3], null);
                 array_remove
                --------------
                 {1, 2, 3}
                (1 row)

                SELECT array_remove(ARRAY [null, 2, 2, 6, 6, 8, 2], 2);
                 array_remove
                --------------
                 {null, 6, 6, 8}
                (1 row)

                SELECT array_remove(ARRAY [null, 2, 2, 6, 6, 8, 2], null);
                 array_remove
                --------------
                 {2, 2, 6, 6, 8, 2}
                (1 row)

                SELECT array_remove(ARRAY [2, 2, 6, 6, 8, 2], elem) FROM (SELECT elem FROM UNNEST(ARRAY [2, 6, 8]) as elem);
                 array_remove
                --------------
                 {6, 6, 8}
                 {2, 2, 8, 2}
                 {2, 2, 6, 6, 2}
                (3 rows)

                SELECT array_remove(ARRAY [2, 2, 6, 6, 8, 2], elem) FROM (SELECT elem FROM UNNEST(ARRAY [2, 6, 8, null]) as elem);
                 array_remove
                --------------
                 {6, 6, 8}
                 {2, 2, 8, 2}
                 {2, 2, 6, 6, 2}
                 {2, 2, 6, 6, 8, 2}
                (4 rows)

                SELECT array_remove(CAST(NULL AS INTEGER ARRAY), 1);
                 array_remove
                --------------
                 NULL
                (1 row)

                SELECT array_remove(CAST(NULL AS INTEGER ARRAY), NULL);
                 array_remove
                --------------
                 NULL
                (1 row)
                """
        );
    }

    @Test
    public void testNullArray() {
        this.queryFailingInCompilation("SELECT array_position(null, 3)", "Illegal use of 'NULL'");
        this.queryFailingInCompilation("SELECT array_max(NULL)", "Cannot apply 'ARRAY_MAX' to arguments of type");
        this.queryFailingInCompilation("SELECT array_min(NULL)", "Cannot apply 'ARRAY_MIN' to arguments of type");
        this.queryFailingInCompilation("SELECT array_prepend(null, 1)", "Illegal use of 'NULL'");
        this.queryFailingInCompilation("SELECT array_remove(NULL, 1)", "Illegal use of 'NULL'");
    }

    @Test
    public void testArrayPrepend() {
        this.qst("""
                SELECT array_prepend(ARRAY [2, 3], 1);
                 array_prepend
                ---------------
                 {1, 2, 3}
                (1 row)

                SELECT array_prepend(ARRAY [2, 3], null);
                 array_prepend
                ---------------
                 {NULL, 2, 3}
                (1 row)

                SELECT array_prepend(ARRAY [2, 3], null::double);
                 array_prepend
                ---------------
                 {NULL, 2, 3}
                (1 row)

                SELECT array_prepend(ARRAY [2.5, 3.5], null::int);
                 array_prepend
                ---------------
                 {NULL, 2.5, 3.5}
                (1 row)

                SELECT array_prepend(ARRAY [2, 3, null], null);
                 array_prepend
                ---------------
                 {NULL, 2, 3, null}
                (1 row)

                SELECT array_prepend(ARRAY [null], null);
                 array_prepend
                ---------------
                 {NULL, null}
                (1 row)

                SELECT array_prepend(ARRAY [null], 1);
                 array_prepend
                ---------------
                 {1, NULL}
                (1 row)
                """
        );
    }

    @Test
    public void testCardinality() {
        this.qst("""
                SELECT cardinality(ARRAY [1]);
                 cardinality
                -------------
                 1
                (1 row)

                SELECT cardinality(ARRAY [1, null]);
                 cardinality
                -------------
                 2
                (1 row)

                SELECT cardinality(null);
                 cardinality
                -------------
                 NULL
                (1 row)
                """
        );
    }

    @Test
    public void testSortArray() {
        this.qst("""
                SELECT sort_array(ARRAY [7, 1, 4, 3]);
                 sort_array
                ------------
                 {1, 3, 4, 7}
                (1 row)

                SELECT sort_array(ARRAY [7, 1, 4, 3], true);
                 sort_array
                ------------
                 {1, 3, 4, 7}
                (1 row)

                SELECT sort_array(ARRAY [7, 1, 4, 3], false);
                 sort_array
                ------------
                 {7, 4, 3, 1}
                (1 row)

                SELECT sort_array(ARRAY [7, 1, null, 4, null, 3], false);
                 sort_array
                ------------
                 {7, 4, 3, 1, null, null}
                (1 row)

                SELECT sort_array(ARRAY [7, 1, null, 4, null, 3], true);
                 sort_array
                ------------
                 {null, null, 1, 3, 4, 7}
                (1 row)

                SELECT sort_array(ARRAY [7e0, 1e0, null, 4e0, null, 3e0], true);
                 sort_array
                ------------
                 {null, null, 1, 3, 4, 7}
                (1 row)

                SELECT sort_array(null);
                 sort_array
                ------------
                 NULL
                (1 row)

                SELECT sort_array(ARRAY [true, false, null]);
                 sort_array
                ------------
                 {null, false, true}
                (1 row)

                SELECT sort_array(ARRAY ['z', 'a', 'c']);
                 sort_array
                ------------
                 { a, c, z}
                (1 row)

                SELECT sort_array(ARRAY ['z', 'a', 'c'], false);
                 sort_array
                ------------
                 { z, c, a}
                (1 row)
                """
        );
    }

    @Test
    public void testArraySize() {
        this.qst("""
                SELECT cardinality(ARRAY [1, 2, 3]);
                 array_size
                ------------
                 3
                (1 row)

                SELECT array_size(ARRAY [1, 2, 3]);
                 array_size
                ------------
                 3
                (1 row)

                SELECT array_size(ARRAY [1]);
                 array_size
                ------------
                 1
                (1 row)

                SELECT array_size(null);
                 array_size
                ------------
                 NULL
                (1 row)

                SELECT array_length(ARRAY [1, 2, 3]);
                 array_length
                ------------
                 3
                (1 row)

                SELECT array_length(ARRAY [1]);
                 array_length
                ------------
                 1
                (1 row)

                SELECT array_length(null);
                 array_length
                ------------
                 NULL
                (1 row)
                """);
    }

    @Test
    public void testArrayReverse() {
        this.qst("""
                SELECT ARRAY_REVERSE(ARRAY [2, 3, 3]);
                 array_reverse
                ---------------
                 {3, 3, 2}
                (1 row)

                SELECT array_reverse(null);
                 array_reverse
                ---------------
                 NULL
                (1 row)

                SELECT array_reverse(ARRAY [1, 2, 3, null]);
                 array_reverse
                ---------------
                 {NULL, 3, 2, 1}
                (1 row)

                SELECT array_reverse(ARRAY [1]);
                 array_reverse
                ---------------
                 {1}
                (1 row)

                SELECT array_reverse(ARRAY [NULL]);
                 array_reverse
                ---------------
                 {NULL}
                (1 row)
                """
        );
    }

    @Test
    public void testArrayMinMax() {
        this.qst("""
                SELECT array_max(ARRAY [9, 1, 2, 4, 8]);
                 array_max
                -----------
                 9
                (1 row)

                SELECT array_max(ARRAY [9, 1, 2, 4, 8, null]);
                 array_max
                -----------
                 9
                (1 row)

                SELECT array_min(ARRAY [9, 1, 2, 4, 8]);
                 array_min
                -----------
                 1
                (1 row)

                SELECT array_min(ARRAY [9, 1, 2, 4, 8, null]);
                 array_min
                -----------
                 1
                (1 row)
                """
        );
    }

    // Test for https://github.com/feldera/feldera/issues/1472
    @Test
    public void testArrayCompact2() {
        this.qst("""
                SELECT array_compact(ARRAY [NULL]);
                 array_compact
                ---------------
                 {}
                (1 row)
                """);
    }

    @Test
    public void testArrayCompact() {
        this.qst("""
                SELECT array_compact(ARRAY [1, null, 2, null]);
                 array_compact
                ---------------
                 {1, 2}
                (1 row)

                SELECT array_compact(ARRAY [1, 2]);
                 array_compact
                ---------------
                 {1, 2}
                (1 row)

                SELECT array_compact(NULL);
                 array_compact
                ---------------
                 NULL
                (1 row)

                SELECT array_compact(ARRAY [1, 2, 3.1, null]);
                 array_compact
                ---------------
                 {1.0, 2.0, 3.1}
                (1 row)

                SELECT array_compact(ARRAY ['a', 'b', null]);
                 array_compact
                ---------------
                 { a, b}
                (1 row)

                SELECT array_compact(ARRAY ['1', NULL, '2', NULL]);
                 array_compact
                ---------------
                 { 1, 2}
                (1 row)

                SELECT array_compact(ARRAY ['a', 'b']);
                 array_compact
                ---------------
                 { a, b}
                (1 row)

                SELECT array_compact(ARRAY [NULL::int]);
                 array_compact
                ---------------
                 {}
                (1 row)

                SELECT array_compact(NULL);
                 array_compact
                ---------------
                 NULL
                (1 row)
                """
        );
    }

    @Test
    public void testArrayDistinct() {
        this.qst("""
                SELECT array_distinct(ARRAY [1, 1, 2, 2, 3, 3]);
                 array_distinct
                ----------------
                 {1, 2, 3}
                (1 row)

                SELECT array_distinct(ARRAY [2, 4, 6, 8, 4, 6]);
                 array_distinct
                -----------------
                 {2,4,6,8}
                (1 row)

                SELECT array_distinct(ARRAY [2, 2, 2, 2]);
                 array_distinct
                ---------------
                 {2}
                (1 row)

                SELECT array_distinct(ARRAY ['a', 'b', 'c', 'b', 'a']);
                 array_distinct
                -----------------
                 { a, b, c}
                (1 row)

                SELECT array_distinct(ARRAY [null, null, null]);
                 array_distinct
                ---------------
                 {NULL}
                (1 row)

                SELECT array_distinct(ARRAY [1, 2, null, 2, null, 3]);
                 array_distinct
                -----------------
                 {1,2,null,3}
                (1 row)

                SELECT array_distinct(ARRAY [null, 1, null, 2, 3]);
                 array_distinct
                -----------------
                 {NULL,1,2,3}
                (1 row)

                SELECT array_distinct(ARRAY [1, 2, 3, 4, 5]);
                 array_distinct
                -----------------
                 {1,2,3,4,5}
                (1 row)

                SELECT array_distinct(NULL);
                 array_distinct
                ----------------
                 NULL
                (1 row)

                SELECT array_distinct(CAST(NULL AS INTEGER ARRAY));
                 array_distinct
                ----------------
                 NULL
                (1 row)
                """
        );
    }

    @Test
    public void issue3272() {
        this.q("""
                SELECT ARRAYS_OVERLAP(array['UC', 'uc', 'f'], array['f']);
                 result
                --------
                 true""");
    }

    @Test
    public void testArraysOverlap() {
        this.qst("""
                SELECT ARRAYS_OVERLAP(null, null);
                 arrays_overlap
                ----------------
                 null
                (1 row)
                
                SELECT ARRAYS_OVERLAP(ARRAY [1, 2, 3], ARRAY [2, 4]);
                 arrays_overlap
                ----------------
                    true
                (1 row)

                SELECT ARRAYS_OVERLAP(ARRAY [1, 2, 3], cast(null as integer array));
                 arrays_overlap
                ----------------
                    NULL
                (1 row)

                SELECT ARRAYS_OVERLAP(ARRAY [1, 2, 3, null], cast(null as integer array));
                 arrays_overlap
                ----------------
                    NULL
                (1 row)

                SELECT ARRAYS_OVERLAP(cast(null as integer array), ARRAY [1, 2, 3]);
                 arrays_overlap
                ----------------
                    NULL
                (1 row)

                SELECT ARRAYS_OVERLAP(cast(null as integer array), ARRAY [1, 2, 3, null]);
                 arrays_overlap
                ----------------
                    NULL
                (1 row)

                SELECT ARRAYS_OVERLAP(ARRAY [null, 1], ARRAY [2, 1]);
                 arrays_overlap
                ----------------
                 true
                (1 row)

                SELECT ARRAYS_OVERLAP(ARRAY [1, 2], ARRAY [1, null]);
                 arrays_overlap
                ----------------
                 true
                (1 row)

                SELECT ARRAYS_OVERLAP(ARRAY [null, 1], ARRAY [2, 1, null]);
                 arrays_overlap
                ----------------
                 true
                (1 row)

                SELECT ARRAYS_OVERLAP(ARRAY [null, 1], ARRAY [2, 3, null]);
                 arrays_overlap
                ----------------
                 true
                (1 row)

                SELECT ARRAYS_OVERLAP(cast(null as integer array), cast(null as integer array));
                 arrays_overlap
                ----------------
                 NULL
                (1 row)

                SELECT ARRAYS_OVERLAP(array[1, 2], array[3]);
                 arrays_overlap
                ----------------
                 false
                (1 row)

                SELECT ARRAYS_OVERLAP(array[3], array[2]);
                 arrays_overlap
                ----------------
                 false
                (1 row)

                SELECT ARRAYS_OVERLAP(array [3], array [1, null]);
                 arrays_overlap
                ----------------
                 false
                (1 row)
                """
        );
    }

    @Test
    public void testArraysOverlapDiffTypes() {
        // fails for the Calcite optimized version as Calcite returns false
        this.queryFailingInCompilation("SELECT ARRAYS_OVERLAP(ARRAY [1, 2, 3], ARRAY [2e0, 4e0])",
                "Cannot apply 'arrays_overlap' to arguments of type");
        this.queryFailingInCompilation("SELECT ARRAYS_OVERLAP(ARRAY [1, 2, 3], ARRAY [2.0, 4.0])",
                "Cannot apply 'arrays_overlap' to arguments of type");
    }

    @Test
    public void testArrayAgg() {
        // Tests from https://cloud.google.com/bigquery/docs/reference/standard-sql/aggregate_functions#array_agg
        this.qst("""
                SELECT ARRAY_AGG(x) AS array_agg FROM UNNEST(ARRAY [2, 1,-2, 3, -2, 1, 2]) AS x;
                +-------------------------+
                | array_agg               |
                +-------------------------+
                | {-2, -2, 1, 1, 2, 2, 3} |
                +-------------------------+
                (1 row)

                SELECT ARRAY_AGG(DISTINCT x) AS array_agg
                FROM UNNEST(ARRAY [2, 1, -2, 3, -2, 1, 2]) AS x;
                +---------------+
                | array_agg     |
                +---------------+
                | {-2, 1, 2, 3} |
                +---------------+
                (1 row)

                SELECT ARRAY_AGG(x IGNORE NULLS) AS array_agg
                FROM UNNEST(ARRAY [NULL, 1, -2, 3, -2, 1, NULL]) AS x;
                +-------------------+
                | array_agg         |
                +-------------------+
                | {-2, -2, 1, 1, 3} |
                +-------------------+
                (1 row)

                WITH vals AS
                  (
                    SELECT 1 x, 'a' y UNION ALL
                    SELECT 1 x, 'b' y UNION ALL
                    SELECT 2 x, 'a' y UNION ALL
                    SELECT 2 x, 'c' y
                  )
                SELECT x, ARRAY_AGG(y) as array_agg
                FROM vals
                GROUP BY x;
                +---------------+
                | x | array_agg |
                +---------------+
                | 1 | { a, b}   |
                | 2 | { a, c}   |
                +---------------+
                (2 rows)""");
    }

    @Test
    public void testOverArrayAgg() {
        // The order of the elements in the array is non-deterministic
        this.qst("""
                SELECT
                  x,
                  ARRAY_AGG(x) OVER (ORDER BY ABS(x)) AS array_agg
                FROM UNNEST(ARRAY [2, 1, -2, 3, -2, 1, 2]) AS x;
                +----+-------------------------+
                | x  | array_agg               |
                +----+-------------------------+
                | 1  | {1, 1}                  |
                | 1  | {1, 1}                  |
                | 2  | {-2, -2, 1, 1, 2, 2}    |
                | -2 | {-2, -2, 1, 1, 2, 2}    |
                | -2 | {-2, -2, 1, 1, 2, 2}    |
                | 2  | {-2, -2, 1, 1, 2, 2}    |
                | 3  | {-2, -2, 1, 1, 2, 2, 3} |
                +----+-------------------------+
                (7 rows)""");
    }

    @Test
    public void testOverArrayAggEmptyFrame() {
        // An empty frame gives an empty array, also when the elements are nullable
        this.qst("""
                SELECT x, ARRAY_AGG(y) OVER (ORDER BY x RANGE BETWEEN 3 PRECEDING AND 1 PRECEDING) AS a
                FROM (VALUES (1, 10), (2, NULL), (6, 30)) AS t(x, y);
                +---+------+
                | x | a    |
                +---+------+
                | 1 | {}   |
                | 2 | {10} |
                | 6 | {}   |
                +---+------+
                (3 rows)""");
    }
    
    @Test
    public void testArrayIntersect() {
        this.qst("""
                select array_intersect(array[2, 3, 3], array[3]);
                 r
                ---
                {3}
                (1 row)

                select array_intersect(array[1], array[2, 3]);
                 r
                ---
                 {}
                (1 row)

                select array_intersect(array[2, null, 2], array[1, 2, null]);
                 r
                ---
                {NULL,2}
                (1 row)
                
                select array_intersect(cast(null as integer array), array[1]);
                 r
                ---
                NULL
                (1 row)
                
                select array_intersect(array[1], cast(null as integer array));
                 r
                ---
                NULL
                (1 row)
                
                select array_intersect(cast(null as integer array), cast(null as integer array));
                 r
                ---
                NULL
                (1 row)""");
    }
    
    @Test
    public void testArrayInsert() {
        this.qst("""
                select array_insert(cast(null as integer array), 3, 4);
                 r
                ---
                NULL
                (1 row)
                
                select array_insert(array[1], cast(null as integer), 4);
                 r
                ---
                NULL
                (1 row)
                
                select array_insert(array[1, 2, 3], 3, 4);
                 r
                ---
                {1, 2, 4, 3}
                (1 row)
                
                select array_insert(array[1, 2, 3], 3, cast(null as integer));
                 r
                ---
                {1, 2, null, 3}
                (1 row)
                
                select array_insert(array[2, 3, 4], 1, 1);
                 r
                ---
                {1, 2, 3, 4}
                (1 row)
                
                select array_insert(array[1, 3, 4], -1, 2);
                 r
                ---
                {1, 3, 4, 2}
                (1 row)
                
                select array_insert(array[1, 3, 4], -3, 2);
                 r
                ---
                {1, 2, 3, 4}
                (1 row)
                
                select array_insert(array[2, 3, null, 4], -6, 1);
                 r
                ---
                {1, null, 2, 3, null, 4}
                (1 row)
                
                select array_insert(array(1, 2, 3), 3, cast(4 as tinyint));
                 r
                ---
                {1, 2, 4, 3}
                (1 row)
                
                select array_insert(array(1, 2, 3), 3, 4.0e0);
                 r
                ---
                {1, 2, 4, 3}
                (1 row)
                
                select array_insert(array(1, 2, 3), 3, cast(4 as bigint));
                 r
                ---
                {1, 2, 4, 3}
                (1 row)
                
                select array_insert(array(1, 2, 3), 3, cast(null as bigint));
                 r
                ---
                {1, 2, null, 3}
                (1 row)
                
                select array_insert(array(1, 2, 3), 3, cast(null as real));
                 r
                ---
                {1, 2, null, 3}
                (1 row)
                
                select array_insert(array(1, 2, 3), 3, cast(null as tinyint));
                 r
                ---
                {1, 2, null, 3}
                (1 row)""");

        // select array_insert(array[array[1,2]], 1, array[1]);
        //  r
        // ---
        // [[1], [1, 2]]"
        // select array_insert(array[array[1,2]], -1, array[1]);
        //  r
        // ---
        // [[1, 2], [1]]
        // select array_insert(array[map[1, 'a']], 1, map[2, 'b']);
        //  r
        // ---
        // [{2=b}, {1=a}]
        // select array_insert(array[map[1, 'a']], -1, map[2, 'b']);
        //  r
        // ---
        // [{1=a}, {2=b}]
    }

    @Test
    public void testArrayInsertRuntimeErrors() {
        this.qf("SELECT array_insert(array[1, 2, 3], 0, 4)",
                "'ARRAY_INSERT' called with position 0");
        this.qf("SELECT array_insert(array[1, 2, 3], 2147483647, 4)",
                "'ARRAY_INSERT' called with position 2147483647");
    }

    @Test
    public void testExists() {
        this.qst("""
                SELECT array_EXISTS(array[1, 2, 3], x -> x > 2);
                result
                ------
                 true
                (1 row)

                SELECT array_exists(array[1, 2, 3], x -> x > 3);
                result
                ------
                 false
                (1 row)

                SELECT array_exists(array[1, 2, 3], x -> false);
                result
                ------
                 false
                (1 row)

                SELECT array_exists(array[1, 2, 3], x -> true);
                result
                ------
                 true
                (1 row)

                SELECT array_exists(CAST(array() AS INT ARRAY), x -> true);
                result
                ------
                 false
                (1 row)

                SELECT array_exists(CAST(array() AS INT ARRAY), x -> false);
                result
                ------
                 false
                (1 row)

                SELECT array_exists(CAST(array() AS INT ARRAY), x -> cast(x as int) = 1);
                result
                ------
                 false
                (1 row)

                SELECT array_exists(array[-1, 2, 3], y -> abs(y) = 1);
                result
                ------
                 true
                (1 row)

                SELECT array_exists(array[-1, 2, 3], y -> abs(y) = 4);
                result
                ------
                 false
                (1 row)

                SELECT array_exists(array[1, 2, 3], x -> x > 2 and x < 4);
                result
                ------
                 true
                (1 row)

                SELECT array_exists(array[array[1, 2], array[3, 4]], x -> x[1] = 1);
                result
                ------
                 true
                (1 row)

                SELECT array_exists(array[array[1, 2], array[3, 4]], x -> x[1] = 5);
                result
                ------
                 false
                (1 row)

                SELECT array_exists(array[null, 3], x -> x > 2 or x < 4);
                result
                ------
                 true
                (1 row)

                SELECT array_exists(array[null, 3], x -> x is null);
                result
                ------
                 true
                (1 row)

                SELECT array_exists(array[null, 3], x -> cast(null as boolean));
                result
                ------
                NULL
                (1 row)

                SELECT array_exists(array[null, 3], x -> x = null);
                result
                ------
                NULL
                (1 row)
                
                SELECT array_exists(cast(null as integer array), x -> x > 2);
                result
                ------
                NULL
                (1 row)""");
    }

    @Test
    public void testArrayExistsTable() {
        var ccs = this.getCCS("""
                CREATE TABLE T(x INT ARRAY);
                CREATE VIEW V AS SELECT ARRAY_EXISTS(x, e -> e % 2 = 0) FROM T;""");
        ccs.stepWeightOne("INSERT INTO T VALUES(ARRAY[1, 2, 3])", """
                  r
                 ------
                  true""");
        ccs.stepWeightOne("INSERT INTO T VALUES(ARRAY())", """
                  r
                 -------
                  false""");
    }

    @Test
    public void testTransform() {
        this.qst("""
                SELECT transform(array[1, 2, 3], x -> x + 3);
                result
                ------
                 { 4, 5, 6 }
                (1 row)

                SELECT transform(array[1, 2, 3], x -> x > 2);
                result
                ------
                 { false, false, true }
                (1 row)

                SELECT transform(array[1, 2, 3], x -> false);
                result
                ------
                 { false, false, false }
                (1 row)

                SELECT transform(array[1, 2, 3], x -> CAST(x as VARCHAR));
                result
                ------
                 { 1, 2, 3}
                (1 row)

                SELECT transform(CAST(array() AS INT ARRAY), x -> true);
                result
                ------
                 {}
                (1 row)

                SELECT transform(CAST(array() AS INT ARRAY), x -> cast(x as varchar));
                result
                ------
                 {}
                (1 row)

                SELECT transform(array[-1, 2, 3], y -> abs(y));
                result
                ------
                 { 1, 2, 3 }
                (1 row)

                SELECT transform(array[1, 2, 3], x -> x > 2 and x < 4);
                result
                ------
                 { false, false, true }
                (1 row)

                SELECT transform(array[array[1, 2], array[3, 4]], x -> x[1]);
                result
                ------
                 { 1, 3 }
                (1 row)

                SELECT transform(array[array[1, 2], array[3, 4]], x -> x[1] + 5);
                result
                ------
                 { 6, 8 }
                (1 row)

                SELECT transform(array[null, 3], x -> x + 2);
                result
                ------
                 { NULL, 5 }
                (1 row)

                SELECT transform(array[null, 3], x -> x is null);
                result
                ------
                 { true, false }
                (1 row)

                SELECT transform(array[null, 3], x -> cast(null as boolean));
                result
                ------
                 { NULL, NULL }
                (1 row)

                SELECT transform(array[null, 3], x -> x = null);
                result
                ------
                 { NULL, NULL }
                (1 row)
                
                SELECT transform(cast(null as integer array), x -> x > 2);
                result
                ------
                NULL
                (1 row)""");
    }

    @Test
    public void testArrayTransformTable() {
        var ccs = this.getCCS("""
                CREATE TABLE T(x INT ARRAY);
                CREATE VIEW V AS SELECT TRANSFORM(x, e -> e % 2) FROM T;""");
        ccs.stepWeightOne("INSERT INTO T VALUES(ARRAY[1, 2, 3])", """
                  r
                 -------------
                  { 1, 0, 1 }""");
        ccs.stepWeightOne("INSERT INTO T VALUES(ARRAY())", """
                  r
                 -------
                  {}""");
    }

    @Test
    public void testArrayFilter() {
        this.qst("""
                SELECT array_filter(array[1, 2, 3], x -> x > 1);
                result
                ------
                 { 2, 3 }
                (1 row)

                SELECT array_filter(array[3, 1, 2], x -> x <> 1);
                result
                ------
                 { 3, 2 }
                (1 row)

                SELECT array_filter(array[1, 2, 3], x -> true);
                result
                ------
                 { 1, 2, 3 }
                (1 row)

                SELECT array_filter(array[1, 2, 3], x -> false);
                result
                ------
                 {}
                (1 row)

                SELECT array_filter(array['a', 'bb', 'ccc'], s -> char_length(s) > 1);
                result
                ------
                 { bb, ccc }
                (1 row)

                SELECT array_filter(CAST(array() AS INT ARRAY), x -> true);
                result
                ------
                 {}
                (1 row)

                SELECT array_filter(array[null, 3, 5], x -> x > 4);
                result
                ------
                 { 5 }
                (1 row)

                SELECT array_filter(array[null, 3], x -> x is null);
                result
                ------
                 { NULL }
                (1 row)

                SELECT array_filter(array[1, 2], x -> cast(null as boolean));
                result
                ------
                 {}
                (1 row)

                SELECT array_filter(cast(null as integer array), x -> x > 2);
                result
                ------
                NULL
                (1 row)

                SELECT array_filter(cast(null as integer array), x -> true);
                result
                ------
                NULL
                (1 row)

                SELECT array_filter(null, x -> true);
                result
                ------
                NULL
                (1 row)

                SELECT array_filter(array[array[1, 2], array[3]], a -> cardinality(a) > 1);
                result
                ------
                 { { 1, 2} }
                (1 row)

                SELECT array_filter(array[array[1, 2], array[3]], a -> array_exists(a, b -> b > 2));
                result
                ------
                 { { 3} }
                (1 row)

                SELECT transform(array[array[1, 2], array[3]], a -> array_filter(a, b -> b > 1));
                result
                ------
                 { { 2}, { 3} }
                (1 row)

                SELECT array_filter(array[array[1, 2], array[3]], a -> array_filter(a, b -> b > 1) = array[2]);
                result
                ------
                 { { 1, 2} }
                (1 row)""");
    }

    @Test
    public void arrayFilterOnNonArrays() {
        // Every rejection is a validation error naming the actual argument types
        String supported = "Supported form(s): ARRAY_FILTER(<ARRAY>, <FUNCTION(ARRAY_ELEMENT_TYPE)->BOOLEAN>)";
        this.queryFailingInCompilation("SELECT array_filter(1, x -> true)",
                "Cannot apply 'array_filter' to arguments of type " +
                        "'array_filter(<INTEGER>, <FUNCTION(ANY) -> BOOLEAN>)'. " + supported);
        this.queryFailingInCompilation("SELECT array_filter('abc', x -> true)",
                "Cannot apply 'array_filter' to arguments of type " +
                        "'array_filter(<CHAR(3)>, <FUNCTION(ANY) -> BOOLEAN>)'. " + supported);
        this.queryFailingInCompilation("SELECT array_filter(MAP['a', 1], x -> true)",
                "Cannot apply 'array_filter' to arguments of type " +
                        "'array_filter(<MAP<CHAR(1), INTEGER>>, <FUNCTION(ANY) -> BOOLEAN>)'. " + supported);
        this.queryFailingInCompilation("SELECT array_filter(ROW(1, 2), x -> true)",
                "Cannot apply 'array_filter' to arguments of type " +
                        "'array_filter(<ROW(INTEGER EXPR$0, INTEGER EXPR$1)>, <FUNCTION(ANY) -> BOOLEAN>)'. " + supported);
        this.queryFailingInCompilation("SELECT array_filter(CAST(1 AS VARIANT), x -> true)",
                "Cannot apply 'array_filter' to arguments of type " +
                        "'array_filter(<VARIANT>, <FUNCTION(ANY) -> BOOLEAN>)'. " + supported);
        this.queryFailingInCompilation("SELECT array_filter(CAST(NULL AS INTEGER), x -> true)",
                "Cannot apply 'array_filter' to arguments of type " +
                        "'array_filter(<INTEGER>, <FUNCTION(ANY) -> BOOLEAN>)'. " + supported);
        // The predicate must be a lambda
        this.queryFailingInCompilation("SELECT array_filter(array[1], 2)",
                "Cannot apply 'array_filter' to arguments of type " +
                        "'array_filter(<INTEGER ARRAY>, <INTEGER>)'. " + supported);
        this.queryFailingInCompilation("SELECT array_filter(array[1], NULL)",
                "Cannot apply 'array_filter' to arguments of type " +
                        "'array_filter(<INTEGER ARRAY>, <NULL>)'. " + supported);
        this.queryFailingInCompilation("SELECT array_filter(array[1], x -> NULL)",
                "Illegal use of 'NULL'");
        this.queryFailingInCompilation("SELECT array_filter(array[1], x -> true, true)",
                "Invalid number of arguments to function 'array_filter'. Was expecting 2 arguments");
        this.queryFailingInCompilation("SELECT array_filter(array[1])",
                "Invalid number of arguments to function 'array_filter'. Was expecting 2 arguments");
        // Nested in another lambda
        this.queryFailingInCompilation(
                "SELECT transform(array[1], a -> array_filter(a, b -> true))",
                "Cannot apply 'array_filter' to arguments of type " +
                        "'array_filter(<INTEGER>, <FUNCTION(ANY) -> BOOLEAN>)'. " + supported);
        this.queryFailingInCompilation(
                "SELECT array_filter(array[1], x -> array_filter(x, y -> true))",
                "Cannot apply 'array_filter' to arguments of type " +
                        "'array_filter(<INTEGER>, <FUNCTION(ANY) -> BOOLEAN>)'. " + supported);
        this.queryFailingInCompilation(
                "SELECT transform(array[array[1]], a -> array_filter(a, 5))",
                "Cannot apply 'array_filter' to arguments of type " +
                        "'array_filter(<INTEGER ARRAY>, <INTEGER>)'. " + supported);
    }

    @Test
    public void testArrayFilterTable() {
        var ccs = this.getCCS("""
                CREATE TABLE T(x INT ARRAY);
                CREATE VIEW V AS SELECT ARRAY_FILTER(x, e -> e % 2 = 0) AS r FROM T;""");
        ccs.stepWeightOne("INSERT INTO T VALUES(ARRAY[1, 2, 3, 4])", """
                  r
                 ----------
                  { 2, 4 }""");
        ccs.stepWeightOne("INSERT INTO T VALUES(ARRAY())", """
                  r
                 -------
                  {}""");
        ccs.stepWeightOne("INSERT INTO T VALUES(NULL)", """
                  r
                 -------
                 NULL""");
    }

    @Test
    public void testArrayFlatten() {
        this.qst("""
                SELECT array_flatten(array[array[1, 2], array[3]]);
                result
                ------
                 { 1, 2, 3 }
                (1 row)

                SELECT array_flatten(array[array[2, 1], array[1]]);
                result
                ------
                 { 2, 1, 1 }
                (1 row)

                SELECT array_flatten(array[array['a'], array['bb', 'ccc']]);
                result
                ------
                 { a, bb, ccc }
                (1 row)

                SELECT array_flatten(CAST(array() AS INT ARRAY ARRAY));
                result
                ------
                 {}
                (1 row)

                SELECT array_flatten(array[CAST(array() AS INT ARRAY), array[1]]);
                result
                ------
                 { 1 }
                (1 row)

                SELECT array_flatten(array[array[1, null], array[2]]);
                result
                ------
                 { 1, NULL, 2 }
                (1 row)

                SELECT array_flatten(array[array[1], null]);
                result
                ------
                NULL
                (1 row)

                SELECT array_flatten(cast(null as int array array));
                result
                ------
                NULL
                (1 row)

                SELECT array_flatten(null);
                result
                ------
                NULL
                (1 row)

                SELECT array_flatten(array[array[array[1]], array[array[2], array[3]]]);
                result
                ------
                 { { 1}, { 2}, { 3} }
                (1 row)

                SELECT array_flatten(transform(array[1, 2], x -> array[x, x + 10]));
                result
                ------
                 { 1, 11, 2, 12 }
                (1 row)

                SELECT transform(array[array[array[1], array[2]]], a -> array_flatten(a));
                result
                ------
                 { { 1, 2} }
                (1 row)""");
    }

    @Test
    public void arrayFlattenOnNonArrays() {
        // Every rejection is a validation error naming the actual argument type
        String supported = "Supported form(s): ARRAY_FLATTEN(<ANY ARRAY ARRAY>)";
        this.queryFailingInCompilation("SELECT array_flatten(array[1, 2])",
                "Cannot apply 'array_flatten' to arguments of type " +
                        "'array_flatten(<INTEGER ARRAY>)'. " + supported);
        this.queryFailingInCompilation("SELECT array_flatten(1)",
                "Cannot apply 'array_flatten' to arguments of type " +
                        "'array_flatten(<INTEGER>)'. " + supported);
        this.queryFailingInCompilation("SELECT array_flatten('abc')",
                "Cannot apply 'array_flatten' to arguments of type " +
                        "'array_flatten(<CHAR(3)>)'. " + supported);
        this.queryFailingInCompilation("SELECT array_flatten(MAP['a', 1])",
                "Cannot apply 'array_flatten' to arguments of type " +
                        "'array_flatten(<MAP<CHAR(1), INTEGER>>)'. " + supported);
        this.queryFailingInCompilation("SELECT array_flatten(ROW(1, 2))",
                "Cannot apply 'array_flatten' to arguments of type " +
                        "'array_flatten(<ROW(INTEGER EXPR$0, INTEGER EXPR$1)>)'. " + supported);
        this.queryFailingInCompilation("SELECT array_flatten(CAST(1 AS VARIANT))",
                "Cannot apply 'array_flatten' to arguments of type " +
                        "'array_flatten(<VARIANT>)'. " + supported);
        this.queryFailingInCompilation("SELECT array_flatten(CAST(NULL AS INTEGER))",
                "Cannot apply 'array_flatten' to arguments of type " +
                        "'array_flatten(<INTEGER>)'. " + supported);
        // An empty array constructor has no element type, so it is not known to hold arrays
        this.queryFailingInCompilation("SELECT array_flatten(array())",
                "Cannot apply 'array_flatten' to arguments of type " +
                        "'array_flatten(<UNKNOWN ARRAY>)'. " + supported);
        this.queryFailingInCompilation("SELECT array_flatten(array[array[1]], 2)",
                "Invalid number of arguments to function 'array_flatten'. Was expecting 1 arguments");
        this.queryFailingInCompilation("SELECT array_flatten()",
                "Invalid number of arguments to function 'array_flatten'. Was expecting 1 arguments");
        // Nested in a lambda: the first validation pass sees the enclosing parameter as
        // ANY, the second one rejects the call with the concrete INTEGER element type
        this.queryFailingInCompilation("SELECT transform(array[1], a -> array_flatten(a))",
                "Cannot apply 'array_flatten' to arguments of type " +
                        "'array_flatten(<INTEGER>)'. " + supported);
    }

    @Test
    public void testArrayFlattenTable() {
        // Column x has nullable inner arrays; the CASE makes only the outer array
        // nullable, since the literal inner arrays are not
        var ccs = this.getCCS("""
                CREATE TABLE T(x INT ARRAY ARRAY, y INT);
                CREATE VIEW V AS SELECT ARRAY_FLATTEN(x) AS r,
                       ARRAY_FLATTEN(CASE WHEN y > 0 THEN ARRAY[ARRAY[1], ARRAY[2]] END) AS n
                FROM T;""");
        ccs.stepWeightOne("INSERT INTO T VALUES(ARRAY[ARRAY[1, 2], ARRAY[3]], 1)", """
                  r         | n
                 -------------------------
                  { 1, 2, 3 } | { 1, 2 }""");
        ccs.stepWeightOne("INSERT INTO T VALUES(ARRAY(), 0)", """
                  r  | n
                 -------------
                  {} |NULL""");
        // A NULL inner array makes the whole result NULL
        ccs.stepWeightOne("INSERT INTO T VALUES(ARRAY[ARRAY[1], NULL], 1)", """
                  r    | n
                 ------------------
                 NULL  | { 1, 2 }""");
        ccs.stepWeightOne("INSERT INTO T VALUES(NULL, 1)", """
                  r    | n
                 ------------------
                 NULL  | { 1, 2 }""");
    }

    @Test
    public void testArraySlice() {
        this.qst("""
                SELECT array_slice(array[1, 2, 3, 4], 2, 2);
                result
                ------
                 { 2, 3 }
                (1 row)

                SELECT array_slice(array[1, 2, 3, 4], 1, 3);
                result
                ------
                 { 1, 2, 3 }
                (1 row)

                SELECT array_slice(array[1, 2, 3, 4], -2, 2);
                result
                ------
                 { 3, 4 }
                (1 row)

                SELECT array_slice(array[1, 2, 3, 4], -4, 1);
                result
                ------
                 { 1 }
                (1 row)

                SELECT array_slice(array[1, 2, 3], 2, 10);
                result
                ------
                 { 2, 3 }
                (1 row)

                SELECT array_slice(array[1, 2, 3], -1, 10);
                result
                ------
                 { 3 }
                (1 row)

                SELECT array_slice(array[1, 2, 3], 4, 2);
                result
                ------
                 {}
                (1 row)

                SELECT array_slice(array[1, 2, 3], -5, 2);
                result
                ------
                 {}
                (1 row)

                SELECT array_slice(array[1, 2, 3], 2, 0);
                result
                ------
                 {}
                (1 row)

                SELECT array_slice(array['a', 'bb', 'ccc'], 2, 2);
                result
                ------
                 { bb, ccc }
                (1 row)

                SELECT array_slice(array[1, null, 3], 1, 2);
                result
                ------
                 { 1, NULL }
                (1 row)

                SELECT array_slice(CAST(array() AS INT ARRAY), 1, 2);
                result
                ------
                 {}
                (1 row)

                SELECT array_slice(cast(null as int array), 1, 2);
                result
                ------
                NULL
                (1 row)

                SELECT array_slice(array[1, 2, 3], null, 2);
                result
                ------
                NULL
                (1 row)

                SELECT array_slice(array[1, 2, 3], 1, null);
                result
                ------
                NULL
                (1 row)""");
    }

    @Test
    public void arraySliceOnWrongArguments() {
        String supported = "Supported form(s): ARRAY_SLICE(<ARRAY>, <INTEGER>, <INTEGER>)";
        this.queryFailingInCompilation("SELECT array_slice(1, 1, 1)",
                "Cannot apply 'array_slice' to arguments of type " +
                        "'array_slice(<INTEGER>, <INTEGER>, <INTEGER>)'. " + supported);
        this.queryFailingInCompilation("SELECT array_slice(MAP['a', 1], 1, 2)",
                "Cannot apply 'array_slice' to arguments of type " +
                        "'array_slice(<MAP<CHAR(1), INTEGER>>, <INTEGER>, <INTEGER>)'. " + supported);
        this.queryFailingInCompilation("SELECT array_slice(array[1], 1)",
                "Invalid number of arguments to function 'array_slice'. Was expecting 3 arguments");
        this.queryFailingInCompilation("SELECT array_slice(array[1], 1, 2, 3)",
                "Invalid number of arguments to function 'array_slice'. Was expecting 3 arguments");
    }

    @Test
    public void testArraySliceRuntimeErrors() {
        // Position 0 is rejected like ARRAY_INSERT's, since positions start at 1
        this.qf("SELECT array_slice(array[1, 2, 3], 0, 2)",
                "'ARRAY_SLICE' called with start 0");
        this.qf("SELECT array_slice(array[1, 2, 3], 1, -1)",
                "'ARRAY_SLICE' called with negative length -1");
    }

    @Test
    public void testArraySliceTable() {
        var ccs = this.getCCS("""
                CREATE TABLE T(x INT ARRAY, start INT, len INT);
                CREATE VIEW V AS SELECT ARRAY_SLICE(x, start, len) AS r FROM T;""");
        ccs.stepWeightOne("INSERT INTO T VALUES(ARRAY[1, 2, 3, 4], 2, 2)", """
                  r
                 ----------
                  { 2, 3 }""");
        ccs.stepWeightOne("INSERT INTO T VALUES(ARRAY[1, 2, 3, 4], -2, 9)", """
                  r
                 ----------
                  { 3, 4 }""");
        ccs.stepWeightOne("INSERT INTO T VALUES(NULL, 1, 2)", """
                  r
                 -------
                 NULL""");
        ccs.stepWeightOne("INSERT INTO T VALUES(ARRAY[1, 2], 1, NULL)", """
                  r
                 -------
                 NULL""");
    }

    @Test
    public void testNestedLambdas() {
        this.qs("""
                SELECT transform(array[array[1, 2], array[3]], a -> transform(a, b -> b + 1));
                result
                ------
                 { { 2, 3}, { 4} }
                (1 row)

                SELECT transform(array[array[1, 2], array[3]], a -> array_exists(a, b -> b > 2));
                result
                ------
                 { false, true }
                (1 row)

                SELECT array_exists(array[array[1, 2], array[3]], a -> array_exists(a, b -> b > 2));
                result
                ------
                 true
                (1 row)

                SELECT array_exists(array[array[1, 2]], a -> cardinality(transform(a, b -> b + 1)) > 1);
                result
                ------
                 true
                (1 row)

                SELECT transform(array[array[array[1]], array[array[2], array[3]]], a -> transform(a, b -> transform(b, c -> c * 2)));
                result
                ------
                 { { { 2} }, { { 4}, { 6} } }
                (1 row)

                SELECT transform(cast(null as int array array), a -> transform(a, b -> b + 1));
                result
                ------
                NULL
                (1 row)

                SELECT transform(array[null, array[1]], a -> transform(a, b -> b + 1));
                result
                ------
                 { NULL, { 2} }
                (1 row)

                SELECT transform(null, x -> x + 1);
                result
                ------
                NULL
                (1 row)

                SELECT array_exists(null, x -> x > 2);
                result
                ------
                NULL
                (1 row)""");
    }

    @Test
    public void testLambdaCse() {
        // Check that a subexpression shared by sibling lambdas must get one CSE variable
        // per closure
        this.qs("""
                SELECT transform(array[3.0e0], e -> e + sqrt(2.5e0) > 5.0e0) AS a,
                       transform(array[9.0e0], e -> e + sqrt(2.5e0) > 5.0e0) AS b;
                 a | b
                -------
                 { false} | { true}
                (1 row)""");
    }

    @Test
    public void testNestedLambdaStreaming() {
        // Verifies that the waterline analysis accepts operator functions
        // that contain nested closures
        var ccs = this.getCCS("""
                CREATE TABLE T(ts TIMESTAMP LATENESS INTERVAL 1 HOURS, x INT ARRAY ARRAY);
                CREATE VIEW V AS SELECT ts, TRANSFORM(x, a -> TRANSFORM(a, b -> b + 1)) AS y
                FROM T WHERE ts > TIMESTAMP '2020-01-01 00:00:00';""");
        ccs.stepWeightOne("INSERT INTO T VALUES('2020-01-01 10:00:00', ARRAY[ARRAY[1, 2], ARRAY[3]])",
                """
                 ts | y
                ------------------------------------------
                 2020-01-01 10:00:00 | { { 2, 3}, { 4} }""");
    }

    @Test
    public void testLambdaDuplication() {
        // Inlining v1's function into v2's, which uses the value twice, deep-copies
        // the lambda; the copies may not share DBSPParameter objects
        var ccs = this.getCCS("""
                CREATE TABLE t(a INT ARRAY);
                CREATE LOCAL VIEW v1 AS SELECT TRANSFORM(a, e -> ABS(e) + ABS(e)) AS y FROM t;
                CREATE VIEW v2 AS SELECT y AS y1, y AS y2 FROM v1;""");
        ccs.stepWeightOne("INSERT INTO t VALUES(ARRAY[1, -2])", """
                 y1 | y2
                ------------------
                 { 2, 4} | { 2, 4}""");
    }

    @Test
    public void failingLambdaCases() {
        // Lambda parameters may not shadow parameters of enclosing lambdas
        this.queryFailingInCompilation(
                "SELECT transform(array[array[1]], a -> transform(a, a -> a + 1))",
                "Duplicate lambda parameter 'a'");
        // The now() value cannot yet be captured inside a lambda
        this.statementsFailingInCompilation("""
                CREATE TABLE T(x BIGINT ARRAY);
                CREATE VIEW V AS SELECT TRANSFORM(x, e -> e + EXTRACT(EPOCH FROM NOW())) FROM T;""",
                "NOW() is not supported inside a lambda expression");
        this.statementsFailingInCompilation("""
                CREATE TABLE T(x BIGINT ARRAY);
                CREATE VIEW V AS SELECT * FROM T WHERE ARRAY_EXISTS(x, e -> e > EXTRACT(EPOCH FROM NOW()));""",
                "NOW() is not supported inside a lambda expression");
        this.queryFailingInCompilation("SELECT array_exists(array(), x -> true)",
                "Could not infer a type for array elements");
        this.queryFailingInCompilation("SELECT array_exists(array[1], (x, y) -> x AND y)",
                "Cannot apply 'array_exists' to arguments of type");
        this.queryFailingInCompilation("SELECT array_exists(array[1], x -> 1)",
                "Cannot apply 'array_exists' to arguments of type");
        this.queryFailingInCompilation("SELECT transform(array(), x -> x)",
                "Could not infer a type for array elements");
        this.queryFailingInCompilation("SELECT transform(array[1], (x, y) -> x + y)",
                "Cannot apply 'transform' to arguments of type");
        this.queryFailingInCompilation("SELECT transform(array[1], x -> x AND true)",
                "Cannot apply 'AND' to arguments of type '<INTEGER> AND <BOOLEAN>'");
        // The ARRAY_FILTER predicate must return a BOOLEAN
        this.queryFailingInCompilation("SELECT array_filter(array[1], x -> x + 1)",
                "Cannot apply 'array_filter' to arguments of type");
        this.queryFailingInCompilation("SELECT array_filter(array[1], (x, y) -> true)",
                "Cannot apply 'array_filter' to arguments of type");
        this.queryFailingInCompilation("SELECT array_filter(array(), x -> true)",
                "Could not infer a type for array elements");
    }

    /** Searches for values that the type of the elements may not represent */
    @Test
    public void searchWiderValue() {
        var ccs = this.getCCS("""
                CREATE TABLE T(ID INT, A INT ARRAY, S VARCHAR(2) ARRAY, C CHAR(2) ARRAY,
                               E INT NOT NULL, B BIGINT, D DECIMAL(10, 2), K VARCHAR);
                CREATE VIEW V AS SELECT ID,
                  ARRAY_REMOVE(A, B) AS RB, ARRAY_REMOVE(A, D) AS RD, ARRAY_REMOVE(ARRAY[E], B) AS RE,
                  ARRAY_REMOVE(S, K) AS RS, ARRAY_REMOVE(C, K) AS RC
                FROM T;
                CREATE VIEW W AS SELECT ID,
                  ARRAY_CONTAINS(A, B) AS CB, ARRAY_CONTAINS(A, D) AS CD, ARRAY_CONTAINS(ARRAY[E], B) AS CE,
                  ARRAY_CONTAINS(S, K) AS CS, ARRAY_POSITION(A, B) AS PB, ARRAY_POSITION(A, D) AS PD,
                  ARRAY_POSITION(ARRAY[E], B) AS PE, ARRAY_POSITION(S, K) AS PS
                FROM T;""");
        ccs.stepMultiView("""
                INSERT INTO T VALUES
                  (0, ARRAY[1, 2, NULL], ARRAY['a', 'ab', NULL], ARRAY['a', 'ab'], 1, 1, 2.0, 'ab'),
                  (1, ARRAY[1, 2, NULL], ARRAY['a', 'ab', NULL], ARRAY['a', 'ab'], 1, 3000000000, 1.5, 'abc'),
                  (2, ARRAY[1, 2, NULL], ARRAY['a', 'ab', NULL], ARRAY['a', 'ab'], 1, NULL, NULL, NULL),
                  (3, ARRAY[1, 2, NULL], ARRAY['a', 'ab', NULL], ARRAY['a', 'ab'], 1, 2, 1.0, 'a'),
                  (4, NULL, NULL, NULL, 1, 3000000000, 1.5, 'abc');""", Map.of("v", """
                 ID | RB            | RD            | RE   | RS             | RC          | weight
                ----------------------------------------------------------------------------------
                 0  | { 2, NULL}    | { 1, NULL}    | {}   | { a,NULL}      | { a }       | 1
                 1  | { 1, 2, NULL} | { 1, 2, NULL} | { 1} | { a, ab,NULL}  | { a , ab}   | 1
                 2  | { 1, 2}       | { 1, 2}       | { 1} | { a, ab}       | { a , ab}   | 1
                 3  | { 1, NULL}    | { 2, NULL}    | { 1} | { ab,NULL}     | { ab}       | 1
                 4  |NULL           |NULL           | { 1} |NULL            |NULL         | 1""", "w", """
                 ID | CB    | CD    | CE    | CS    | PB | PD | PE | PS | weight
                ---------------------------------------------------------------
                 0  | true  | true  | true  | true  | 1  | 2  | 1  | 2  | 1
                 1  | false | false | false | false | 0  | 0  | 0  | 0  | 1
                 2  | true  | true  | false | true  | 3  | 3  | 0  | 3  | 1
                 3  | true  | true  | false | true  | 2  | 1  | 0  | 1  | 1
                 4  |       |       | false |       |    |    | 0  |    | 1"""));
    }

    /** Like '=', a search compares a REAL and a DECIMAL as REAL.  Validated on DuckDB,
     * where a search for NULL returns NULL */
    @Test
    public void searchReal() {
        var ccs = this.getCCS("""
                CREATE TABLE T(C DECIMAL(10, 2), R REAL, AR REAL ARRAY, AC DECIMAL(10, 2) ARRAY);
                CREATE VIEW V AS SELECT C,
                  ARRAY_CONTAINS(AR, C) AS CR, ARRAY_CONTAINS(AC, R) AS CC,
                  ARRAY_POSITION(AR, C) AS PR, ARRAY_POSITION(AC, R) AS PC,
                  CARDINALITY(ARRAY_REMOVE(AR, C)) AS RR, ARRAY_REMOVE(AC, R) AS RC
                FROM T;
                CREATE VIEW W AS SELECT C,
                  ARRAY_CONTAINS(ARRAY[CAST(0.1 AS REAL)], C) AS CR, ARRAY_CONTAINS(ARRAY[0.1, 0.5], R) AS CC,
                  ARRAY_POSITION(ARRAY[CAST(0.1 AS REAL)], C) AS PR, ARRAY_POSITION(ARRAY[0.1, 0.5], R) AS PC,
                  CARDINALITY(ARRAY_REMOVE(ARRAY[CAST(0.1 AS REAL)], C)) AS RR, ARRAY_REMOVE(ARRAY[0.1, 0.5], R) AS RC
                FROM T;""");
        ccs.stepMultiView("""
                INSERT INTO T VALUES
                  (0.1, 0.1, ARRAY[CAST(0.1 AS REAL), CAST(0.5 AS REAL)], ARRAY[0.1, 0.5]),
                  (0.11, 0.11, ARRAY[CAST(0.1 AS REAL), CAST(0.5 AS REAL)], ARRAY[0.1, 0.5]),
                  (NULL, NULL, ARRAY[CAST(0.1 AS REAL), CAST(0.5 AS REAL)], ARRAY[0.1, 0.5]);""", Map.of("v", """
                 C    | CR    | CC    | PR | PC | RR | RC            | weight
                --------------------------------------------------------------
                 0.10 | true  | true  | 1  | 1  | 1  | { 0.50}       | 1
                 0.11 | false | false | 0  | 0  | 2  | { 0.10, 0.50} | 1
                      | false | false | 0  | 0  | 2  | { 0.10, 0.50} | 1""", "w", """
                 C    | CR    | CC    | PR | PC | RR | RC          | weight
                ------------------------------------------------------------
                 0.10 | true  | true  | 1  | 1  | 0  | { 0.5}      | 1
                 0.11 | false | false | 0  | 0  | 1  | { 0.1, 0.5} | 1
                      | false | false | 0  | 0  | 1  | { 0.1, 0.5} | 1"""));
    }

    /** DECIMAL types with the maximum precision: no type can represent all values of A and X, and
     * the type of B can represent all values of Y.  Validated on DuckDB */
    @Test
    public void searchLargeDecimal() {
        var ccs = this.getCCS("""
                CREATE TABLE T(A DECIMAL(38, 0) ARRAY, X DECIMAL(38, 10), B DECIMAL(38, 10) ARRAY, Y DECIMAL(10, 2));
                CREATE VIEW V AS SELECT
                  X, ARRAY_REMOVE(A, X) AS R, ARRAY_CONTAINS(B, Y) AS C, ARRAYS_OVERLAP(B, ARRAY[Y]) AS O
                FROM T;""");
        ccs.step("""
                INSERT INTO T VALUES
                  (ARRAY[1, 2], 2, ARRAY[1, 2.5], 2.5),
                  (ARRAY[1, 2], 1.5, ARRAY[1, 2.5], 2.25);""", """
                 X            | R       | C     | O     | weight
                -------------------------------------------------
                 2.0000000000 | { 1}    | true  | true  | 1
                 1.5000000000 | { 1, 2} | false | false | 1""");
    }

    /** ARRAY_REMOVE accepts a VARIANT or a string that does not convert to the type of the elements */
    @Test
    public void removeInconvertible() {
        var ccs = this.getCCS("""
                CREATE TABLE T(ID INT, A INT ARRAY, U UUID ARRAY, V VARCHAR ARRAY, S VARCHAR);
                CREATE VIEW Z AS SELECT ID,
                  ARRAY_REMOVE(A, CAST(S AS VARIANT)) AS RA, CARDINALITY(ARRAY_REMOVE(U, S)) AS RU,
                  CARDINALITY(ARRAY_REMOVE(V, U[1])) AS RV
                FROM T;""");
        ccs.stepWeightOne("""
                INSERT INTO T VALUES
                  (0, ARRAY[1, NULL], ARRAY[UUID '550e8400-e29b-41d4-a716-446655440000'],
                   ARRAY['550e8400-e29b-41d4-a716-446655440000'], '550E8400-E29B-41D4-A716-446655440000'),
                  (1, ARRAY[1, NULL], ARRAY[UUID '550e8400-e29b-41d4-a716-446655440000', NULL], ARRAY['zz'], '1'),
                  (2, ARRAY[1, NULL], ARRAY[UUID '550e8400-e29b-41d4-a716-446655440000', NULL], NULL, NULL);""", """
                 ID | RA         | RU | RV
                ---------------------------
                 0  | { 1, NULL} | 0  | 0
                 1  | { NULL}    | 2  | 1
                 2  | { 1}       | 1  |""");
    }

    /** ARRAY_REMOVE needs a cast to the type of the elements; the other functions need a type in
     * which they can compare the value with the elements */
    @Test
    public void searchIncomparable() {
        for (String[] test : new String[][] {
                { "ARRAY_CONTAINS(A, W)", "Implicit conversion between INT and VARIANT not supported" },
                { "ARRAY_POSITION(U, S)", "Implicit conversion between UUID and VARCHAR not supported" },
                { "MAP_CONTAINS_KEY(M, W)", "Implicit conversion between INT and VARIANT not supported" },
                { "ARRAY_REMOVE(D, I)", "DATE is not comparable to INTEGER" },
                { "ARRAY_REMOVE(A, X)", "INTEGER is not comparable to TIME" }}) {
            this.statementsFailingInCompilation("""
                    CREATE TABLE T(A INT ARRAY, U UUID ARRAY, D DATE ARRAY, M MAP<INT, INT>,
                                   W VARIANT, S VARCHAR, I INT, X TIME);
                    CREATE VIEW Z AS SELECT\s""" + test[0] + " AS R FROM T;", test[1]);
        }
    }

    /** The compiler rejects arrays with different element types, but the elements can have
     * different lengths or precisions */
    @Test
    public void overlapDifferentLengths() {
        var ccs = this.getCCS("""
                CREATE TABLE T(ID INT, S VARCHAR(2) ARRAY, K VARCHAR, D DECIMAL(5, 1) ARRAY, X DECIMAL(10, 2));
                CREATE VIEW V AS SELECT ID,
                  ARRAYS_OVERLAP(S, ARRAY[K]) AS A, ARRAYS_OVERLAP(ARRAY[K], S) AS B,
                  ARRAYS_OVERLAP(ARRAY[K], ARRAY['ab', 'abcd']) AS C,
                  ARRAYS_OVERLAP(D, ARRAY[X]) AS E
                FROM T;""");
        ccs.stepWeightOne("""
                INSERT INTO T VALUES
                  (0, ARRAY['ab'], 'ab', ARRAY[1.5], 1.5),
                  (1, ARRAY['ab'], 'abc', ARRAY[1.5], 1.51),
                  (2, ARRAY['x'], 'abcd', ARRAY[1.5], 12345678.5);""", """
                 ID | A     | B     | C     | E
                ------------------------------------
                 0  | true  | true  | true  | true
                 1  | false | false | false | false
                 2  | false | false | true  | false""");
    }

    /** ARRAY_CONTAINS with a ROW element type and a literal ROW argument */
    @Test
    public void containsRowLiteral() {
        var ccs = this.getCCS("""
                CREATE TYPE user_def AS(i1 INT, v1 VARCHAR NULL);
                CREATE TABLE T(ID INT, UDT user_def);
                CREATE VIEW V AS SELECT ID, ARRAY_CONTAINS(ARRAY[UDT], (4, 'cat')) AS R FROM T;""");
        ccs.stepWeightOne("""
                INSERT INTO T VALUES (0, (4, 'cat')), (1, (4, 'dog'));""", """
                 ID | R
                -----------
                 0  | true
                 1  | false""");
    }
}
