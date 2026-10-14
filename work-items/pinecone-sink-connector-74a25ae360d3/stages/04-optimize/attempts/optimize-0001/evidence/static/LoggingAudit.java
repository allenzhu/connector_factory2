import com.github.javaparser.StaticJavaParser;
import com.github.javaparser.ast.expr.ArrayCreationExpr;
import com.github.javaparser.ast.expr.Expression;
import com.github.javaparser.ast.expr.MethodCallExpr;
import com.github.javaparser.ast.stmt.CatchClause;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;

public class LoggingAudit {
    public static void main(String[] arguments) throws Exception {
        int files = 0;
        int exceptionLogs = 0;
        int expectedFallbacks = 0;
        for (Path path : Files.walk(Path.of(arguments[0])).filter(file -> file.toString().endsWith(".java")).toList()) {
            var unit = StaticJavaParser.parse(path);
            files++;
            for (MethodCallExpr call : unit.findAll(MethodCallExpr.class)) {
                if (!Set.of("trace", "debug", "info", "warn", "error").contains(call.getNameAsString()) ||
                        call.getScope().isEmpty() || !call.getScope().orElseThrow().toString().equals("log")) continue;
                for (MethodCallExpr nested : call.findAll(MethodCallExpr.class)) {
                    if (Set.of("getMessage", "apiKey", "openAiApiKey", "value", "getRecordValueList")
                            .contains(nested.getNameAsString())) {
                        throw new AssertionError("unsafe logger expression: " + path + ":" + call.getBegin().orElseThrow().line);
                    }
                }
                var caught = call.findAncestor(CatchClause.class);
                if (caught.isEmpty()) continue;
                String throwable = caught.orElseThrow().getParameter().getNameAsString();
                Expression last = call.getArgument(call.getArguments().size() - 1);
                if (last instanceof ArrayCreationExpr array && array.getInitializer().isPresent()) {
                    var values = array.getInitializer().orElseThrow().getValues();
                    last = values.get(values.size() - 1);
                }
                while (last.isCastExpr()) last = last.asCastExpr().getExpression();
                if (last.isNameExpr() && last.asNameExpr().getNameAsString().equals(throwable)) {
                    exceptionLogs++;
                    System.out.println("PASS Throwable final argument " + path.getFileName() + ":" + call.getBegin().orElseThrow().line);
                } else if (path.getFileName().toString().equals("VectorConverter.java") &&
                        call.findAncestor(com.github.javaparser.ast.body.MethodDeclaration.class).orElseThrow()
                                .getNameAsString().equals("getVectorId") &&
                        caught.orElseThrow().getParameter().getType().toString().equals("DataException")) {
                    expectedFallbacks++;
                    System.out.println("PASS expected missing-ID UUID fallback; no diagnostic stack required");
                } else {
                    throw new AssertionError("exception logger lacks Throwable: " + path + ":" + call.getBegin().orElseThrow().line);
                }
            }
        }
        if (files != 15 || exceptionLogs != 8 || expectedFallbacks != 1) {
            throw new AssertionError("unexpected audit coverage: " + files + ", " + exceptionLogs + ", " + expectedFallbacks);
        }
        System.out.println("PASS exception logging AST audit: production_files=" + files + ", throwable_logs=" + exceptionLogs +
                ", expected_fallbacks=" + expectedFallbacks);
    }
}
