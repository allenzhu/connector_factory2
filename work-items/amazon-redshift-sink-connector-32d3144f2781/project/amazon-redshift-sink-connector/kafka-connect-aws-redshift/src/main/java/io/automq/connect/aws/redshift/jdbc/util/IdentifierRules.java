package io.automq.connect.aws.redshift.jdbc.util;

import java.util.ArrayList;
import java.util.List;

public class IdentifierRules {
    public static final String UNSUPPORTED_QUOTE = " ";
    private static final String DEFAULT_QUOTE = "\"";
    private static final String DEFAULT_ID_DELIM = ".";
    public static final IdentifierRules DEFAULT = new IdentifierRules(".", "\"");
    private final String leadingQuoteString;
    private final String trailingQuoteString;
    private final String identifierDelimiter;

    public IdentifierRules(String quoteString) {
        this(".", quoteString, quoteString);
    }

    public IdentifierRules(String delimiter, String quoteString) {
        this(delimiter, quoteString, quoteString);
    }

    public IdentifierRules(
        String identifierDelimiter, String leadingQuoteString, String trailingQuoteString) {
        this.leadingQuoteString = leadingQuoteString != null ? leadingQuoteString : "\"";
        this.trailingQuoteString = trailingQuoteString != null ? trailingQuoteString : "\"";
        this.identifierDelimiter = identifierDelimiter != null ? identifierDelimiter : ".";
    }

    public String identifierDelimiter() {
        return this.identifierDelimiter;
    }

    public String leadingQuoteString() {
        return this.leadingQuoteString;
    }

    public String trailingQuoteString() {
        return this.trailingQuoteString;
    }

    public ExpressionBuilder expressionBuilder() {
        return new ExpressionBuilder(this);
    }

    public List<String> parseQualifiedIdentifier(String fqn) {
        String orig = fqn;
        String delim = this.identifierDelimiter();
        String lead = this.leadingQuoteString();
        String trail = this.trailingQuoteString();
        List<String> parts = new ArrayList<>();

        do {
            String segment;
            if (!lead.equals(" ") && fqn.startsWith(lead)) {
                int end = fqn.indexOf(trail, lead.length());
                if (end < 0) {
                    throw new IllegalArgumentException(
                        "Failure parsing fully qualified identifier; missing trailing quote in "
                            + orig);
                }

                segment = fqn.substring(lead.length(), end);
                fqn = fqn.substring(end + trail.length());
                if (fqn.startsWith(delim)) {
                    fqn = fqn.substring(delim.length());
                    if (fqn.isEmpty()) {
                        throw new IllegalArgumentException(
                            "Failure parsing fully qualified identifier; ends in delimiter "
                                + orig);
                    }
                }
            } else {
                int index = fqn.indexOf(delim, 0);
                if (index == -1) {
                    segment = fqn;
                    fqn = "";
                } else {
                    segment = fqn.substring(0, index);
                    fqn = fqn.substring(index + delim.length());
                    if (fqn.isEmpty()) {
                        throw new IllegalArgumentException(
                            "Failure parsing fully qualified identifier; ends in delimiter "
                                + orig);
                    }
                }
            }

            parts.add(segment);
        } while (fqn.length() > 0);

        return parts;
    }

    public IdentifierRules escapeQuotesWith(String prefix) {
        return prefix != null && !prefix.isEmpty()
            ? new IdentifierRules(
                this.identifierDelimiter,
                prefix + this.leadingQuoteString,
                prefix + this.trailingQuoteString)
            : this;
    }
}
