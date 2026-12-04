package io.automq.connect.http;

import com.google.common.collect.ImmutableSet;

import org.apache.commons.lang3.StringUtils;

import java.util.Collections;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class TemplateUrlUtils {
    private static final String REGEX = "\\$\\{(.)*?}";
    private static final Pattern PATTERN = Pattern.compile("\\$\\{(.)*?}");
    private static final String REPLACEMENT_TOKEN = "confluentHttpSinkTemplateVariable";
    private static final Set<String> NON_INTERESTING_TOKENS = Set.of("key", "topic");
    public static final int MAX_DEPTH_ALLOWED = 10;

    private TemplateUrlUtils() {
    }

    public static Set<String> getInterestingTemplateTokensFromUrl(String url) {
        if (StringUtils.isEmpty((CharSequence) url)) {
            return Collections.emptySet();
        }
        ImmutableSet.Builder<String> interestingTokensBuilder = ImmutableSet.builder();
        Matcher m = PATTERN.matcher(url);
        while (m.find()) {
            String transformedToken = m.group();
            transformedToken = transformedToken.replace("$", "");
            transformedToken = transformedToken.replace("{", "");
            if (NON_INTERESTING_TOKENS.contains(
                    transformedToken = transformedToken.replace("}", ""))) continue;
            interestingTokensBuilder.add(transformedToken);
        }
        return interestingTokensBuilder.build();
    }

    public static String replaceAllTemplateTokensInUrl(String url) {
        url = url.replaceAll(REGEX, REPLACEMENT_TOKEN);
        return url;
    }

    public static boolean doesUrlContainInterestingTemplateTokens(String url) {
        return !TemplateUrlUtils.getInterestingTemplateTokensFromUrl(url).isEmpty();
    }
}
