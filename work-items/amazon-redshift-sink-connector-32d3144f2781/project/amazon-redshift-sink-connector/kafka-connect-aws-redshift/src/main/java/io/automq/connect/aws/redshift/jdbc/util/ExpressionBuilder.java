package io.automq.connect.aws.redshift.jdbc.util;

import org.apache.kafka.connect.errors.ConnectException;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;

public class ExpressionBuilder {
    protected static final QuoteMethod DEFAULT_QUOTE_METHOD = QuoteMethod.ALWAYS;
    private static final String[] FORBIDDEN_IDENTIFIER_SEQUENCES =
        new String[]{";", "--", "/*", "*/"};
    private static final String FORBIDDEN_UNQUOTED_IDENTIFIER_CHARS = "\"`'[](),";
    private final IdentifierRules rules;
    private final StringBuilder sb = new StringBuilder();
    private QuoteMethod quoteSqlIdentifiers = DEFAULT_QUOTE_METHOD;
    private ExpressionBuilder.StringLiteralEscaping stringLiteralEscaping =
        ExpressionBuilder.StringLiteralEscaping.STANDARD;
    private boolean validateIdentifiers = true;
    private List<String> extraForbiddenUnquotedSequences = Collections.emptyList();

    public static ExpressionBuilder.Transform<String> quote() {
        return (builder, input) -> builder.appendColumnName(input);
    }

    public static ExpressionBuilder.Transform<ColumnId> columnNames() {
        return (builder, input) -> builder.appendColumnName(input.name());
    }

    public static ExpressionBuilder.Transform<ColumnId> columnNamesWith(String appended) {
        return (builder, input) -> {
            builder.appendColumnName(input.name());
            builder.append(appended);
        };
    }

    public static ExpressionBuilder.Transform<ColumnId> placeholderInsteadOfColumnNames(
        String str) {
        return (builder, input) -> builder.append(str);
    }

    public static ExpressionBuilder.Transform<ColumnId> columnNamesWithPrefix(String prefix) {
        return (builder, input) -> {
            builder.append(prefix);
            builder.appendColumnName(input.name());
        };
    }

    public static ExpressionBuilder create() {
        return new ExpressionBuilder();
    }

    public ExpressionBuilder setStringLiteralEscaping(
        ExpressionBuilder.StringLiteralEscaping escaping) {
        this.stringLiteralEscaping =
            escaping != null ? escaping : ExpressionBuilder.StringLiteralEscaping.STANDARD;
        return this;
    }

    public ExpressionBuilder setExtraForbiddenUnquotedSequences(Collection<String> sequences) {
        List<String> nonEmpty = new ArrayList<>();
        if (sequences != null) {
            for (String sequence : sequences) {
                if (sequence != null && !sequence.isEmpty()) {
                    nonEmpty.add(sequence);
                }
            }
        }

        this.extraForbiddenUnquotedSequences = Collections.unmodifiableList(nonEmpty);
        return this;
    }

    public ExpressionBuilder setValidateIdentifiers(boolean validate) {
        this.validateIdentifiers = validate;
        return this;
    }

    static ExpressionBuilder createForDisplay() {
        return new ExpressionBuilder().setValidateIdentifiers(false);
    }

    public ExpressionBuilder() {
        this(null);
    }

    public ExpressionBuilder(IdentifierRules rules) {
        this.rules = rules != null ? rules : IdentifierRules.DEFAULT;
    }

    public ExpressionBuilder setQuoteIdentifiers(QuoteMethod method) {
        this.quoteSqlIdentifiers = method != null ? method : DEFAULT_QUOTE_METHOD;
        return this;
    }

    public ExpressionBuilder escapeQuotesWith(String prefix) {
        return prefix != null && !prefix.isEmpty()
            ? new ExpressionBuilder(this.rules.escapeQuotesWith(prefix))
            : this;
    }

    public ExpressionBuilder appendIdentifierDelimiter() {
        this.sb.append(this.rules.identifierDelimiter());
        return this;
    }

    public ExpressionBuilder appendLeadingQuote() {
        return this.appendLeadingQuote(QuoteMethod.ALWAYS);
    }

    protected ExpressionBuilder appendLeadingQuote(QuoteMethod method) {
        if (method == QuoteMethod.ALWAYS) {
            sb.append(rules.leadingQuoteString());
        }
        return this;
    }

    public ExpressionBuilder appendTrailingQuote() {
        return this.appendTrailingQuote(QuoteMethod.ALWAYS);
    }

    protected ExpressionBuilder appendTrailingQuote(QuoteMethod method) {
        if (method == QuoteMethod.ALWAYS) {
            sb.append(rules.trailingQuoteString());
        }
        return this;
    }

    public ExpressionBuilder appendStringQuote() {
        this.sb.append("'");
        return this;
    }

    public ExpressionBuilder appendStringQuoted(Object name) {
        String value = String.valueOf(name);
        boolean escapeBackslash =
            this.stringLiteralEscaping == ExpressionBuilder.StringLiteralEscaping.BACKSLASH
                || this.stringLiteralEscaping
                        == ExpressionBuilder.StringLiteralEscaping
                            .ESCAPE_STRING_SYNTAX
                    && value.indexOf(92) >= 0;
        if (escapeBackslash) {
            value = value.replace("\\", "\\\\");
            if (this.stringLiteralEscaping
                == ExpressionBuilder.StringLiteralEscaping.ESCAPE_STRING_SYNTAX) {
                this.sb.append('E');
            }
        }

        this.appendStringQuote();
        this.sb.append(value.replace("'", "''"));
        this.appendStringQuote();
        return this;
    }

    @Deprecated
    public ExpressionBuilder appendIdentifier(String name, boolean quoted) {
        return this.appendIdentifier(name, quoted ? QuoteMethod.ALWAYS : QuoteMethod.NEVER);
    }

    public ExpressionBuilder appendIdentifier(String name, QuoteMethod quoted) {
        return this.appendIdentifierText(name, quoted);
    }

    public ExpressionBuilder appendTableName(String name) {
        return this.appendTableName(name, this.quoteSqlIdentifiers);
    }

    public ExpressionBuilder appendTableName(String name, QuoteMethod quote) {
        return this.appendIdentifierText(name, quote);
    }

    public ExpressionBuilder appendColumnName(String name) {
        return this.appendColumnName(name, this.quoteSqlIdentifiers);
    }

    public ExpressionBuilder appendColumnName(String name, QuoteMethod quote) {
        return this.appendIdentifierText(name, quote);
    }

    public ExpressionBuilder appendIdentifierQuoted(String name) {
        return this.appendIdentifierText(name, QuoteMethod.ALWAYS);
    }

    private ExpressionBuilder appendIdentifierText(String name, QuoteMethod quote) {
        boolean quoted = quote == QuoteMethod.ALWAYS && this.supportsQuotedIdentifiers();
        if (name != null && this.validateIdentifiers) {
            this.validateIdentifier(name, quoted);
        }

        this.appendLeadingQuote(quote);
        if (quoted && name != null) {
            String trailing = this.rules.trailingQuoteString();
            this.sb.append(name.replace(trailing, trailing + trailing));
        } else {
            this.sb.append(name);
        }

        this.appendTrailingQuote(quote);
        return this;
    }

    private boolean supportsQuotedIdentifiers() {
        String trailing = this.rules.trailingQuoteString();
        return !trailing.isEmpty() && !trailing.equals(" ");
    }

    private void validateIdentifier(String name, boolean quoted) {
        if (!quoted) {
            rejectContainedSequences(name, Arrays.asList(FORBIDDEN_IDENTIFIER_SEQUENCES));
            rejectContainedSequences(name, this.extraForbiddenUnquotedSequences);
        }

        for (int i = 0; i < name.length(); i++) {
            char c = name.charAt(i);
            if (Character.isISOControl(c)) {
                throw invalidIdentifier(
                    name, String.format("control character U+%04X", Integer.valueOf(c)));
            }

            if (!quoted) {
                this.validateUnquotedIdentifierChar(name, c);
            }
        }
    }

    private static void rejectContainedSequences(String name, List<String> sequences) {
        for (String sequence : sequences) {
            if (name.contains(sequence)) {
                throw invalidIdentifier(name, "'" + sequence + "'");
            }
        }
    }

    private void validateUnquotedIdentifierChar(String name, char c) {
        if (!Character.isWhitespace(c) && !Character.isSpaceChar(c)) {
            if ("\"`'[](),".indexOf(c) >= 0
                || this.rules.leadingQuoteString().indexOf(c) >= 0
                || this.rules.trailingQuoteString().indexOf(c) >= 0) {
                throw invalidIdentifier(name, "'" + c + "'");
            }
        } else {
            throw invalidIdentifier(name, "whitespace");
        }
    }

    private static ConnectException invalidIdentifier(String name, String reason) {
        StringBuilder printable = new StringBuilder(name.length());

        for (int i = 0; i < name.length(); i++) {
            char c = name.charAt(i);
            printable.append(Character.isISOControl(c) ? '?' : c);
        }

        return new ConnectException(
            String.format(
                "Identifier '%s' contains %s, which is not allowed in a generated SQL"
                    + " identifier because it could alter the statement. Rename the field"
                    + " or table.",
                printable, reason));
    }

    public ExpressionBuilder appendBinaryLiteral(byte[] value) {
        return this.append("x'").append(BytesUtil.toHex(value)).append("'");
    }

    public ExpressionBuilder appendNewLine() {
        this.sb.append(System.lineSeparator());
        return this;
    }

    @Deprecated
    public ExpressionBuilder append(Object obj, boolean useQuotes) {
        return this.append(obj, useQuotes ? QuoteMethod.ALWAYS : QuoteMethod.NEVER);
    }

    public ExpressionBuilder append(Object obj, QuoteMethod useQuotes) {
        if (obj instanceof ExpressionBuilder.Expressable) {
            ((ExpressionBuilder.Expressable) obj).appendTo(this, useQuotes);
        } else if (obj != null) {
            this.sb.append(obj);
        }

        return this;
    }

    public ExpressionBuilder append(Object obj) {
        return this.append(obj, this.quoteSqlIdentifiers);
    }

    public <T> ExpressionBuilder append(T obj, ExpressionBuilder.Transform<T> transform) {
        if (transform != null) {
            transform.apply(this, obj);
        } else {
            this.append(obj);
        }

        return this;
    }

    public ExpressionBuilder.ListBuilder<Object> appendList() {
        return new ExpressionBuilder.BasicListBuilder<>();
    }

    public ExpressionBuilder appendMultiple(String delimiter, String expression, int times) {
        for (int i = 0; i < times; i++) {
            if (i > 0) {
                this.append(delimiter);
            }

            this.append(expression);
        }

        return this;
    }

    @Override
    public String toString() {
        return this.sb.toString();
    }

    protected class BasicListBuilder<T> implements ExpressionBuilder.ListBuilder<T> {
        private final String delimiter;
        private final ExpressionBuilder.Transform<T> transform;
        private boolean first = true;

        BasicListBuilder() {
            this(", ", null);
        }

        BasicListBuilder(String delimiter, ExpressionBuilder.Transform<T> transform) {
            this.delimiter = delimiter;
            this.transform = transform != null ? transform : ExpressionBuilder::append;
        }

        @Override
        public ExpressionBuilder.ListBuilder<T> delimitedBy(String delimiter) {
            return ExpressionBuilder.this.new BasicListBuilder<>(delimiter, this.transform);
        }

        @Override
        public <R> ExpressionBuilder.ListBuilder<R> transformedBy(
            ExpressionBuilder.Transform<R> transform) {
            return ExpressionBuilder.this.new BasicListBuilder<>(this.delimiter, transform);
        }

        @Override
        public ExpressionBuilder of(Iterable<? extends T> objects) {
            for (T obj : objects) {
                if (this.first) {
                    this.first = false;
                } else {
                    ExpressionBuilder.this.append(this.delimiter);
                }

                ExpressionBuilder.this.append(obj, this.transform);
            }

            return ExpressionBuilder.this;
        }
    }

    @FunctionalInterface
    public interface Expressable {
        void appendTo(ExpressionBuilder builder, boolean quoted);

        default void appendTo(ExpressionBuilder builder, QuoteMethod useQuotes) {
            if (useQuotes == QuoteMethod.ALWAYS) {
                appendTo(builder, true);
            }
        }
    }

    public interface ListBuilder<T> {
        ExpressionBuilder.ListBuilder<T> delimitedBy(String delimiter);

        <R> ExpressionBuilder.ListBuilder<R> transformedBy(
            ExpressionBuilder.Transform<R> transform);

        ExpressionBuilder of(Iterable<? extends T> items);

        default ExpressionBuilder of(
            Iterable<? extends T> objects1, Iterable<? extends T> objects2) {
            this.of(objects1);
            return this.of(objects2);
        }

        default ExpressionBuilder of(
            Iterable<? extends T> objects1,
            Iterable<? extends T> objects2,
            Iterable<? extends T> objects3) {
            this.of(objects1);
            this.of(objects2);
            return this.of(objects3);
        }
    }

    public static enum StringLiteralEscaping {
        STANDARD,
        BACKSLASH,
        ESCAPE_STRING_SYNTAX;
    }

    @FunctionalInterface
    public interface Transform<T> {
        void apply(ExpressionBuilder builder, T item);
    }
}
