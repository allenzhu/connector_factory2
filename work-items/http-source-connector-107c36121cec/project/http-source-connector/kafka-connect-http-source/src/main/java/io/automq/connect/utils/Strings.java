package io.automq.connect.utils;

import java.util.Collection;
import java.util.Locale;
import java.util.Objects;
import java.util.stream.Collectors;

public class Strings {
    public static String toLowerCase(String str) {
        return str == null ? null : str.toLowerCase(Locale.getDefault());
    }

    public static String toUpperCase(String str) {
        return str == null ? null : str.toUpperCase(Locale.getDefault());
    }

    public static boolean isNullOrEmpty(String str) {
        return str == null || str.isEmpty();
    }

    public static boolean isNullOrBlank(String str) {
        return str == null || str.trim().isEmpty();
    }

    public static boolean isNotEmpty(String str) {
        return !Strings.isNullOrEmpty(str);
    }

    public static boolean isNotBlank(String str) {
        return !Strings.isNullOrBlank(str);
    }

    public static boolean isAllLowerCase(String str) {
        return Strings.isTrueForAllCharacters(str, Character::isLowerCase);
    }

    public static boolean isAlphanumeric(String str) {
        return Strings.isTrueForAllCharacters(str, Character::isLetterOrDigit);
    }

    public static <E> String readableJoin(CharSequence delim, Collection<E> items) {
        return "either "
                + items.stream()
                        .map(o -> o != null ? o.toString() : null)
                        .collect(Collectors.joining(", or "));
    }

    @Deprecated
    public static <E> String join(CharSequence delim, Collection<E> items) {
        return "either "
                + items.stream()
                        .map(o -> o != null ? o.toString() : null)
                        .collect(Collectors.joining(", or "));
    }

    public static boolean isTrueForAllCharacters(String str, CharPredicate predicate) {
        if (Strings.isNullOrBlank(str)) {
            return true;
        }
        for (int i = 0; i < str.length(); ++i) {
            if (predicate.test(str.charAt(i))) continue;
            return false;
        }
        return true;
    }

    public static int firstIndexOf(String str, char c1, char c2) {
        return Strings.firstIndexOf(str, c1, c2, 0);
    }

    public static int firstIndexOf(String str, char c1, char c2, int startIndex) {
        int c1Index = str.indexOf(c1, startIndex);
        int c2Index = str.indexOf(c2, startIndex);
        if (c1Index == -1) {
            return c2Index;
        }
        if (c2Index == -1) {
            return c1Index;
        }
        return Math.min(c1Index, c2Index);
    }

    public static String removeLeadingWhitespace(String input) {
        int index;
        int len = Objects.requireNonNull(input).length();
        if (len == 0) {
            return input;
        }
        char[] val = input.toCharArray();
        for (index = 0; index < len && val[index] <= ' '; ++index) {}
        return index > 0 ? input.substring(index, len) : input;
    }

    public static String removeTrailingWhitespace(String input) {
        int len = Objects.requireNonNull(input).length();
        if (len == 0) {
            return input;
        }
        char[] val = input.toCharArray();
        while (len > 0 && val[len - 1] <= ' ') {
            --len;
        }
        return len < input.length() ? input.substring(0, len) : input;
    }

    @FunctionalInterface
    public static interface CharPredicate {
        public boolean test(char var1);

        public default CharPredicate and(CharPredicate other) {
            Objects.requireNonNull(other);
            return value -> this.test(value) && other.test(value);
        }

        public default CharPredicate negate() {
            return value -> !this.test(value);
        }

        public default CharPredicate or(CharPredicate other) {
            Objects.requireNonNull(other);
            return value -> this.test(value) || other.test(value);
        }
    }
}
