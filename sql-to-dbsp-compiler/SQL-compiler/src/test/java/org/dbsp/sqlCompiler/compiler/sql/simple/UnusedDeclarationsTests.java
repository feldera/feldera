package org.dbsp.sqlCompiler.compiler.sql.simple;

import org.dbsp.sqlCompiler.compiler.errors.CompilerMessages;
import org.dbsp.sqlCompiler.compiler.frontend.calciteCompiler.UsedDeclarations;
import org.dbsp.sqlCompiler.compiler.sql.tools.BaseSQLTests;
import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;

/** Tests for {@link UsedDeclarations} */
public class UnusedDeclarationsTests extends BaseSQLTests {
    List<CompilerMessages.Message> unusedWarnings(String program) {
        var cc = this.getCC(program);
        List<CompilerMessages.Message> result = new ArrayList<>();
        for (CompilerMessages.Message message : cc.compiler.messages.messages)
            if (message.errorType.equals(UsedDeclarations.WARNING))
                result.add(message);
        return result;
    }

    /** The line of each unused declaration warning */
    List<String> warnings(String program) {
        List<String> result = new ArrayList<>();
        for (CompilerMessages.Message message : this.unusedWarnings(program))
            for (String line : message.toString().split("\n"))
                if (line.contains("warning: "))
                    result.add(line.replace("(no input file):", ""));
        return result;
    }

    void assertWarnings(String program, String... expected) {
        Assert.assertEquals(List.of(expected), this.warnings(program));
    }

    void assertNoWarnings(String program) {
        this.assertWarnings(program);
    }

    @Test
    public void rendered() {
        List<CompilerMessages.Message> messages = this.unusedWarnings("""
                CREATE TABLE T(x INT);
                CREATE FUNCTION f(x INT) RETURNS INT AS x + 1;
                CREATE VIEW V AS SELECT x FROM T;""");
        Assert.assertEquals(1, messages.size());
        Assert.assertEquals("""
                (no input file): Unused declaration
                (no input file):2:17: warning: Unused declaration: Function 'f' is not used
                    2|CREATE FUNCTION f(x INT) RETURNS INT AS x + 1;
                                      ^
                    3|CREATE VIEW V AS SELECT x FROM T;""", messages.get(0).toString().stripTrailing());
    }

    @Test
    public void unused() {
        this.assertWarnings("""
                CREATE FUNCTION f(x INT) RETURNS INT AS x + 1;
                CREATE FUNCTION r(x INT) RETURNS INT;
                CREATE LINEAR AGGREGATE a(x INT) RETURNS INT;
                CREATE TYPE s AS (x INT);
                CREATE TYPE "Q" AS (x INT);
                CREATE TABLE T(x INT);
                CREATE VIEW V AS SELECT x FROM T;""",
                "1:17: warning: Unused declaration: Function 'f' is not used",
                "2:17: warning: Unused declaration: Function 'r' is not used",
                "3:25: warning: Unused declaration: Aggregate 'a' is not used",
                "4:13: warning: Unused declaration: Type 's' is not used",
                "5:13: warning: Unused declaration: Type 'Q' is not used");
    }

    @Test
    public void directlyUsed() {
        this.assertNoWarnings("""
                CREATE FUNCTION f(x INT) RETURNS INT AS x + 1;
                CREATE FUNCTION d() RETURNS INT AS 5;
                CREATE FUNCTION r(x INT) RETURNS INT;
                CREATE LINEAR AGGREGATE a(x INT) RETURNS INT;
                CREATE TYPE s AS (x INT);
                CREATE TYPE c AS (x INT);
                CREATE TYPE "Q" AS (x INT);
                CREATE TABLE T(x INT DEFAULT d(), y s, z "Q");
                CREATE VIEW V AS SELECT f(x), r(x), CAST(ROW(x) AS c) FROM T;
                CREATE VIEW W AS SELECT a(x) FROM T GROUP BY y;""");
    }

    @Test
    public void transitive() {
        // Only the unused function r names b, and only b names a
        this.assertWarnings("""
                CREATE TYPE a AS (x INT);
                CREATE TYPE b AS (y a);
                CREATE FUNCTION r(v b) RETURNS INT;
                CREATE FUNCTION g(x INT) RETURNS INT AS x * 2;
                CREATE FUNCTION f(x INT) RETURNS INT AS g(x) + 1;
                CREATE FUNCTION h(x INT) RETURNS INT AS x - 1;
                CREATE FUNCTION k(x INT) RETURNS INT AS h(x) + 1;
                CREATE TABLE T(x INT);
                CREATE VIEW V AS SELECT k(x) FROM T;""",
                "1:13: warning: Unused declaration: Type 'a' is not used",
                "2:13: warning: Unused declaration: Type 'b' is not used",
                "3:17: warning: Unused declaration: Function 'r' is not used",
                "4:17: warning: Unused declaration: Function 'g' is not used",
                "5:17: warning: Unused declaration: Function 'f' is not used");
    }

    @Test
    public void castInFunctionBody() {
        // A type named only in the body of an unused function
        this.assertWarnings("""
                CREATE TYPE c AS (x INT);
                CREATE FUNCTION f(x INT) RETURNS c AS CAST(ROW(x) AS c);
                CREATE TABLE T(x INT);
                CREATE VIEW V AS SELECT x FROM T;""",
                "1:13: warning: Unused declaration: Type 'c' is not used",
                "2:17: warning: Unused declaration: Function 'f' is not used");
        // Uses in a query and in the body of a used function
        this.assertNoWarnings("""
                CREATE TYPE c AS (x INT);
                CREATE FUNCTION f(x INT) RETURNS INT AS CAST(ROW(x) AS c).x;
                CREATE TABLE T(x INT);
                CREATE VIEW V AS SELECT f(x) FROM T;""");
    }
}
