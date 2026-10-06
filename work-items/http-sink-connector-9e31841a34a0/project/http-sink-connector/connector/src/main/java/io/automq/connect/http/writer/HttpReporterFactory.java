package io.automq.connect.http.writer;

import io.automq.connect.http.config.BehaviorOnError;
import io.automq.connect.http.config.ReportErrorAs;
import io.automq.connect.reporter.Reporter;

class HttpReporterFactory {
    private final Reporter reporter;
    private final ReportErrorAs reportErrorAs;
    private final BehaviorOnError behaviorOnError;

    HttpReporterFactory(
            ReportErrorAs reportErrorAs, Reporter reporter, BehaviorOnError behaviorOnError) {
        this.reporter = reporter;
        this.reportErrorAs = reportErrorAs;
        this.behaviorOnError = behaviorOnError;
    }

    public HttpAsyncReporter createReporter() {
        return new HttpAsyncReporter(this.reportErrorAs, this.behaviorOnError, this.reporter);
    }
}
