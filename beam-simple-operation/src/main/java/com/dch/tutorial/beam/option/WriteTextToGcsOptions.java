package com.dch.tutorial.beam.option;

import org.apache.beam.sdk.options.Description;
import org.apache.beam.sdk.options.PipelineOptions;
import org.apache.beam.sdk.options.Validation;

/**
 * Interface used to manage options of the write text to GCS pipeline.
 *
 * @see org.apache.beam.sdk.options.PipelineOptions
 */
public interface WriteTextToGcsOptions extends PipelineOptions {

    @Validation.Required
    @Description("Output path prefix, e.g. gs://my-bucket/path/result.txt")
    String getOutput();

    void setOutput(String output);
}
