package org.dbsp.sqlCompiler.compiler.sql.simple;

import org.dbsp.sqlCompiler.compiler.sql.tools.SqlIoTest;
import org.junit.Test;

/** Tests taken from Calcite SqlOperatorTest */
public class CalciteSqlOperatorTest extends SqlIoTest {
    @Test
    public void testIf() {
        this.qst("""
                SELECT if(1 = 2, 1, 2);
                 result
                --------
                 2
                (1 row)
                
                SELECT if('abc'='xyz', 'abc', 'xyz');
                 result
                --------
                 xyz
                (1 row)
                
                SELECT if(substring('abc',1,2)='ab', 'abc', 'xyz');
                 result
                --------
                 abc
                (1 row)
                
                SELECT if(substring('abc',1,2)='ab', 'abc', 'xyz');
                 result
                --------
                 abc
                (1 row)

                SELECT if(nullif(true,false), 5, 10);
                 result
                --------
                 5
                (1 row)
                
                SELECT if(nullif(true,true), 5, 10);
                 result
                --------
                 10
                (1 row)
                
                SELECT if(nullif(true,true), 5, 10);
                 result
                --------
                 10
                (1 row)""");
    }

    @Test
    public void testRegexReplace2Func() {
        this.qst("""
                select regexp_replace('a b c', 'b');
                 r
                ---
                 a  c
                (1 row)

                select regexp_replace('abc1 def2 ghi3', '[a-z]+');
                 r
                ---
                 1 2 3
                (1 row)

                select regexp_replace('100-200', '(\\d+)');
                 r
                ---
                 -
                (1 row)

                select regexp_replace('100-200', '(-)');
                 r
                ---
                 100200
                (1 row)""");
    }

    @Test
    public void testRegexReplace3Func() {
        // Spaces are significant in these outputs
        this.qs("""
                select regexp_replace('a b c', 'b', 'X');
                 r
                ---
                 a X c
                (1 row)
                
                select regexp_replace('abc def ghi', '[a-z]+', 'X');
                 r
                ---
                 X X X
                (1 row)
                
                select regexp_replace('100-200', '(\\d+)', 'num');
                 r
                ---
                 num-num
                (1 row)
                
                select regexp_replace('100-200', '(-)', '###');
                 r
                ---
                 100###200
                (1 row)
                
                select regexp_replace(cast(null as varchar), '(-)', '###');
                 r
                ---
                NULL
                (1 row)
                
                select regexp_replace('100-200', cast(null as varchar), '###');
                 r
                ---
                NULL
                (1 row)
                
                select regexp_replace('100-200', '(-)', cast(null as varchar));
                 r
                ---
                NULL
                (1 row)
                
                select regexp_replace('abc\t
                def\t
                ghi', '\t', '+');
                 r
                ---
                 abc+\\ndef+\\nghi
                (1 row)
                
                select regexp_replace('abc\t\ndef\t\nghi', '\t\n', '+');
                 r
                ---
                 abc+def+ghi
                (1 row)
                
                select regexp_replace('abc\t\ndef\t\nghi', '\\w+', '+');
                 r
                ---
                 +\t\\n+\t\\n+
                (1 row)""");
    }

    @Test public void testRegexpReplaceCapture() {
        // modified from BigQuery, which uses a different syntax for capture groups.
        this.qs("""
                select regexp_replace('abc16', 'b(.*)(\\d)', '$2${1}X');
                 r
                ---
                 a6c1X
                (1 row)
                
                select regexp_replace('a\\bc56a\\bc37', 'b(.)(\\d)', '$2${0}X');
                 r
                ----
                 a\\5bc5X6a\\3bc3X7
                (1 row)
                
                select regexp_replace('abcdefghijabc', 'abc(.)', '$$123xyz');
                 r
                ---
                 $123xyzefghijabc
                (1 row)
                
                select regexp_replace('abcdefghijabc', 'abc(.)', '\1xy');
                 r
                ---
                 \1xyefghijabc
                (1 row)
                
                select regexp_replace('abc123', 'b(.*)(\\d)', '\\$ $\\');
                 r
                ---
                 a\\$ $\\
                (1 row)""");
    }

    @Test
    public void testDocs() {
        this.qst("""
                select regexp_replace('1078910', '[^01]');
                 r
                -----
                 1010
                (1 row)
                
                select regexp_replace('deep fried', '(?<first>\\w+)\\s+(?<second>\\w+)', '${first}_$second');
                 r
                ---
                 deep_fried
                (1 row)
                
                select regexp_replace('Springsteen, Bruce', '([^,\\s]+),\\s+(\\S+)', '$2 $1');
                 r
                ----
                 Bruce Springsteen
                (1 row)
                
                select regexp_replace('Springsteen, Bruce', '(?<last>[^,\\s]+),\\s+(?<first>\\S+)', '$first $last');
                 r
                ---
                 Bruce Springsteen
                (1 row)""");
    }
    
    @Test
    public void testConcatWithSeparator() {
        this.qst("""
                select concat_ws(',', 'a');
                 r
                ---
                 a
                (1 row)
                
                select concat_ws(',', 'a', 'b', null, 'c');
                 r
                ---
                 a,b,c
                (1 row)
                
                select concat_ws(',', cast('a' as varchar), cast('b' as varchar));
                 r
                ---
                 a,b
                (1 row)
                
                select concat_ws(',', cast('a' as varchar(2)), cast('b' as varchar(1)));
                 r
                ---
                 a,b
                (1 row)
                
                select concat_ws(',', '', '', '');
                 r
                ---
                 ,,
                (1 row)
                
                select concat_ws(',', null, null, null);
                 r
                ----
                \s
                (1 row)
                
                -- returns null if the separator is null
                select concat_ws(null, 'a', 'b');
                 r
                ---
                NULL
                (1 row)
                
                select concat_ws(null, null, null);
                 r
                ---
                NULL
                (1 row)
                
                select concat_ws('', cast('a' as varchar(2)), cast('b' as varchar(1)));
                 r
                ---
                 ab
                (1 row)
                
                select concat_ws('', '', '', '');
                 r
                ---
                \s
                (1 row)""");
        this.statementsFailingInCompilation("create view V as SELECT concat_ws(',')",
                "Invalid number of arguments to function 'CONCAT_WS'");
    }

    @Test
    public void testMapContainsKey() {
        this.qst("""
                select map_contains_key(map[1, 'a', 2, 'b'], 1);
                 r
                ---
                 t
                (1 row)
                
                select map_contains_key(map[1, 'a'], 1);
                 r
                ---
                 t
                (1 row)
                
                select map_contains_key(map[1, 'a'], 2);
                 r
                ---
                 f
                (1 row)
                
                select map_contains_key(map['foo', 1], 'foo');
                 r
                ---
                 t
                (1 row)

                select map_contains_key(map['foo', 1], 'bar');
                 r
                ---
                 f
                (1 row)

                select map_contains_key(map[cast(1 as double), 2], cast(1 as double));
                 r
                ---
                 t
                (1 row)

                select map_contains_key(map[array(1), array(2)], array[nullif(1, 0)]);
                 r
                ---
                 t
                (1 row)

                select map_contains_key(map[array(1), array(2)], array[1, null]);
                 r
                ---
                 f
                (1 row)

                select map_contains_key(map[array(1), array(2)], array(1));
                 r
                ---
                 t
                (1 row)

                select map_contains_key(map[array[array(1)], 1], array[array[nullif(1, 0)]]);
                 r
                ---
                 t
                (1 row)

                select map_contains_key(map[row(1, 2), 1], row(1, nullif(2, 0)));
                 r
                ---
                 t
                (1 row)

                select map_contains_key(map[row(1, 2), 1], row(1, nullif(2, 2)));
                 r
                ---
                 f
                (1 row)

                select map_contains_key(map[row(1, nullif(2, 0)), 1], row(1, 2));
                 r
                ---
                 t
                (1 row)

                select map_contains_key(cast(null as map<int, varchar>), 1);
                 r
                ---
                NULL
                (1 row)
                
                select map_contains_key(map[1, 'a'], cast(null as integer));
                 r
                ---
                NULL
                (1 row)
                
                select map_contains_key(cast(null as map<int, varchar>), cast(null as integer));
                 r
                ---
                NULL
                (1 row)""");
        this.statementsFailingInCompilation("create view v as select map_contains_key(map['foo', 1], 1)",
                "is not comparable to INTEGER");
        this.statementsFailingInCompilation("create view v as select map_contains_key(map[1, 1], 'foo')",
                "INTEGER is not comparable to CHAR");
    }

    @Test
    public void testMapContainsKeyNumericCoercion() {
        this.qst("""
                select map_contains_key(map[1, 'a'], cast(1 as bigint)) as present,
                       map_contains_key(map[cast(1 as bigint), 'a'], 2) as missing;
                 present | missing
                ---------+---------
                 t       | f
                (1 row)""");
    }

    @Test
    public void testMapContainsKeyNullMap() {
        this.qst("""
                select map_contains_key(null, 1) is null as integer_key,
                       map_contains_key(null, null) is null as null_key;
                 integer_key | null_key
                -------------+----------
                 t           | t
                (1 row)""");
        this.statementsFailingInCompilation("create view v as select map_contains_key(null, missing)",
                "Column 'missing' not found");
    }

    @Test
    public void testMapContainsKeyTable() {
        var ccs = this.getCCS("""
                CREATE TABLE T(a INT ARRAY, r ROW(x INT, y INT NULL) NOT NULL);
                CREATE VIEW V AS SELECT map_contains_key(map[array[1], 1], a) AS a,
                       map_contains_key(map[row(1, 2), 1], r) AS r
                FROM T;""");
        ccs.stepWeightOne("INSERT INTO T VALUES(ARRAY[1], ROW(1, 2))", """
                  a    | r
                 -------------
                  true | true""");
        ccs.stepWeightOne("INSERT INTO T VALUES(ARRAY[1, NULL], ROW(1, NULL))", """
                  a     | r
                 ---------------
                  false | false""");
        ccs.stepWeightOne("INSERT INTO T VALUES(NULL, ROW(2, 2))", """
                  a    | r
                 --------------
                 NULL  | false""");
    }
}
