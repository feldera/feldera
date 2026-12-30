package org.dbsp.sqlCompiler.compiler.visitors.inner;

import java.time.DateTimeException;
import java.time.LocalDate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Recognizes the strings that the runtime can cast to DATE, TIME, and TIMESTAMP, after trimming.
 * The runtime accepts more strings than SQL literals: numbers with fewer digits, spaces before a number,
 * and 60 seconds. */
final class RuntimeDateStrings {
    // Like the runtime, a possessive quantifier takes all the digits that it can
    private static final String DATE =
            "(?<year>\\+\\d++|\\d{1,4}+)-\\s*+(?<month>\\d{1,2}+)-\\s*+(?<day>\\d{1,2}+)";
    private static final String TIME =
            "(?<hour>\\d{1,2}+):\\s*+(?<minute>\\d{1,2}+):\\s*+(?<second>\\d{1,2}+)(\\.\\d+)?";
    private static final Pattern DATE_PATTERN = Pattern.compile(DATE);
    private static final Pattern TIME_PATTERN = Pattern.compile(TIME);
    private static final Pattern TIMESTAMP_PATTERN = Pattern.compile(DATE + "\\s*+" + TIME);

    private RuntimeDateStrings() {}

    private static int field(Matcher matcher, String name) {
        return Integer.parseInt(matcher.group(name));
    }

    private static boolean isLegalDate(Matcher matcher) {
        try {
            int year = field(matcher, "year");
            LocalDate.of(year, field(matcher, "month"), field(matcher, "day")); // executed for exception
            return year >= 1 && year <= 9999;
        } catch (DateTimeException | NumberFormatException ex) {
            return false;
        }
    }

    private static boolean isLegalTime(Matcher matcher) {
        return field(matcher, "hour") < 24 && field(matcher, "minute") < 60 && field(matcher, "second") <= 60;
    }

    static boolean isDate(String value) {
        Matcher matcher = DATE_PATTERN.matcher(value);
        return matcher.matches() && isLegalDate(matcher);
    }

    static boolean isTime(String value) {
        Matcher matcher = TIME_PATTERN.matcher(value);
        return matcher.matches() && isLegalTime(matcher);
    }

    /** A date alone is midnight of that day */
    static boolean isTimestamp(String value) {
        Matcher matcher = TIMESTAMP_PATTERN.matcher(value);
        return matcher.matches() ? isLegalDate(matcher) && isLegalTime(matcher) : isDate(value);
    }
}
