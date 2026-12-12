package io.automq.connect.s3.shaded.format;

import java.util.Objects;

public class RecordViewSetter {
    protected RecordView recordView = new RecordViews.ValueRecordView();

    public void setRecordView(RecordView recordView) {
        this.recordView = Objects.requireNonNull(recordView);
    }
}
