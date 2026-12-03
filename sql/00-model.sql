-- The text model the agent uses, hosted by Confluent (Flink native inference): no external
-- connection or API key. cc-setup fills in ${CC_MODEL} from your settings; see .env.example.
-- IF NOT EXISTS keeps a model that is already there.
CREATE MODEL IF NOT EXISTS `coldchain_model`
INPUT (prompt STRING)
OUTPUT (response STRING)
WITH (
  'provider' = 'confluent',
  'task' = 'text_generation',
  'confluent.model' = '${CC_MODEL}',
  'confluent.params.max_tokens' = '50000'
);
