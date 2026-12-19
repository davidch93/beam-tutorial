# Simple Operation Tutorial
Apache Beam simple operation on Pipeline tutorial.

## Example Application
1. `WordCountApplication`: Pipeline that counts the number of words.
2. `WordCountStreamingApplication`: Pipeline that stream the input then counts the number of words.
3. `WriteTextToGcsApplication`: Pipeline that write text to GCS.
4. `MultipleWordCountPipelineApplication`: Branching pipeline that stream the input then counts the number of words.


## Running `WriteTextToGcsApplication`
The output path is required and passed with `--output`. It is used as the prefix of the written file(s), so use a
bucket and path you can write to. Run it from the repository root:

```sh
mvn -pl beam-simple-operation compile exec:java \
  -Dexec.mainClass=com.dch.tutorial.beam.WriteTextToGcsApplication \
  -Dexec.args="--output=gs://<your-bucket>/<path>/result.txt"
```

Without `--output` the pipeline fails at startup. Local paths such as `--output=/tmp/result.txt` also work with the
default DirectRunner; GCS access needs Google credentials (e.g. `gcloud auth application-default login`).
