package io.automq.connect.s3.format;

import static java.util.Objects.requireNonNull;

import io.automq.connect.s3.format.RecordViews.ValueRecordView;

public class RecordViewSetter {
    protected RecordView recordView = new ValueRecordView();

    public void setRecordView(RecordView recordView) {
        this.recordView = requireNonNull(recordView);
    }
}
