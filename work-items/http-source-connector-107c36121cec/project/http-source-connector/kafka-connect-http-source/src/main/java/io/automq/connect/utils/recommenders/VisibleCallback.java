package io.automq.connect.utils.recommenders;

import java.util.Map;

@FunctionalInterface
public interface VisibleCallback {
    public static final VisibleCallback ALWAYS_VISIBLE = (configItem, settings) -> true;

    public boolean visible(String var1, Map<String, Object> var2);
}
