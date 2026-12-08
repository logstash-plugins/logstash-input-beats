# encoding: utf-8
require "logstash/event"
require "logstash/timestamp"
require "logstash/inputs/beats"
require_relative "../../support/shared_examples"
require "spec_helper"

describe LogStash::Inputs::Beats::DecodedEventTransform do
  let(:config) do
    {
      "port" => 0,
      "type" => "example",
      "tags" => "beats"
    }
  end

  let(:input) do
    LogStash::Inputs::Beats.new(config).tap do |i|
      i.register
    end
  end
  let(:event) { LogStash::Event.new }
  let(:map) do
    {
      "@metadata" =>  { "hello" => "world"},
      "super" => "mario"
    }
  end

  subject { described_class.new(input).transform(event, map) }

  include_examples "Common Event Transformation", :disabled, "host"
  include_examples "Common Event Transformation", :v1, "[@metadata][input][beats][host][name]"
  include_examples "Common Event Transformation", :v8, "[@metadata][input][beats][host][name]"

  it "tags the event" do
    expect(subject.get("tags")).to include("beats_input_codec_plain_applied")
  end

  it "merges the other data from the map to the event" do
    expect(subject.get("super")).to eq(map["super"])
    expect(subject.get("@metadata")).to include(map["@metadata"])
  end

  context "when the event already has a hash at a field the map sets" do
    let(:event) { LogStash::Event.new("field" => { "a" => 1 }) }

    context "and the decoded value is a string" do
      let(:map) { { "field" => "plain string" } }

      it "replaces the hash with the decoded value" do
        expect { subject }.not_to raise_error
        expect(subject.get("field")).to eq("plain string")
      end
    end

    context "and the decoded value is a hash" do
      let(:map) { { "field" => { "b" => 2 } } }

      it "merges the decoded hash into the existing one" do
        expect(subject.get("field")).to eq("a" => 1, "b" => 2)
      end
    end
  end

  context "map contains a timestamp" do
    context "when its valid" do
      let(:timestamp) { Time.now }
      let(:map) { super().merge({"@timestamp" => timestamp }) }
     
      it "uses as the event timestamp" do
        expect(subject.get("@timestamp")).to eq(LogStash::Timestamp.coerce(timestamp)) 
      end
    end

    context "when its not valid" do
      let(:map) { super().merge({"@timestamp" => "invalid" }) }

      it "fallback the current time" do
        expect(subject.get("@timestamp")).to be_kind_of(LogStash::Timestamp)
      end
    end
  end

  context "when the map doesn't provide a timestamp" do
    it "fallback the current time" do
      expect(subject.get("@timestamp")).to be_kind_of(LogStash::Timestamp)
    end
  end

  context "when the codec is a base_codec wrapper" do
    before { config.update("codec" => BeatsInputTest::DummyCodec.new) }
    it "gets the codec config name from the base codec" do
      expect(subject.get("tags")).to include("beats_input_codec_dummy_applied")
    end
  end

  context "when configured to not include codec tag" do
    before { config.update("include_codec_tag" => false) }
    it "does not tag the event" do
      expect(subject.get("tags")).not_to include("beats_input_codec_plain_applied")
    end
  end
end
