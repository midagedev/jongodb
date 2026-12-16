package org.jongodb.engine;

import org.bson.Document;

/** Thrown when a write produces a document that the collection validator rejects. */
public final class DocumentValidationException extends RuntimeException {
    private final transient Document errInfo;

    DocumentValidationException(final Document errInfo) {
        super("Document failed validation");
        this.errInfo = errInfo;
    }

    public Document errInfo() {
        return errInfo;
    }
}
