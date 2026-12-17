package io.automq.connect.aws.redshift.jdbc.util;

import com.google.re2j.Pattern;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Function;

public class TableCollectionUtils {
    private TableCollectionUtils() {
    }

    public static List<TableId> filterTables(
        List<TableId> tables, Set<String> inclusionRegex, Set<String> exclusionRegex) {
        List<TableId> filteredTables = new ArrayList<>();

        for (TableId table : tables) {
            String tableString = table.toUnquotedString();
            boolean includeMatch = matchesAny(tableString, inclusionRegex);
            boolean excludeMatch = matchesAny(tableString, exclusionRegex);
            if (includeMatch && !excludeMatch) {
                filteredTables.add(table);
            }
        }

        return new ArrayList<>(new LinkedHashSet<>(filteredTables));
    }

    public static <T> boolean validateEachTableMatchesExactlyOneRegex(
        List<String> regexes,
        List<T> tableIds,
        Function<T, String> tableIdToString,
        Consumer<String> problemReporter) {
        for (T tableId : tableIds) {
            int matchCount = 0;

            for (String regex : regexes) {
                if (Pattern.matches(regex, tableIdToString.apply(tableId))) {
                    matchCount++;
                }
            }

            if (matchCount == 0) {
                problemReporter.accept(
                    "Included table '"
                        + tableId.toString()
                        + "' does not match any of the provided regexes");
                return false;
            }

            if (matchCount > 1) {
                problemReporter.accept(
                    "Included table '"
                        + tableId.toString()
                        + "' matches more than one of the provided regexes");
                return false;
            }
        }

        return true;
    }

    private static boolean matchesAny(String tableString, Set<String> regexSet) {
        if (regexSet != null && !regexSet.isEmpty()) {
            for (String regex : regexSet) {
                if (Pattern.matches(regex, tableString)) {
                    return true;
                }
            }

            return false;
        } else {
            return false;
        }
    }
}
