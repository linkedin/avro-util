
package com.linkedin.avro.fastserde.generated.serialization.AVRO_1_11;

import java.io.File;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.URI;
import java.net.URL;
import java.util.List;
import java.util.Map;
import com.linkedin.avro.fastserde.FastSerializer;
import com.linkedin.avro.fastserde.customized.DatumWriterCustomization;
import com.linkedin.avro.fastserde.generated.avro.AnotherSubRecord;
import com.linkedin.avro.fastserde.generated.avro.StringableRecord;
import com.linkedin.avro.fastserde.generated.avro.StringableSubRecord;
import org.apache.avro.io.Encoder;
import org.apache.avro.util.Utf8;

public class StringableRecord_SpecificSerializer_842267318
    implements FastSerializer<StringableRecord>
{


    public void serialize(StringableRecord data, Encoder encoder, DatumWriterCustomization customization)
        throws IOException
    {
        serializeStringableRecord0(data, (encoder), (customization));
    }

    @SuppressWarnings("unchecked")
    public void serializeStringableRecord0(StringableRecord data, Encoder encoder, DatumWriterCustomization customization)
        throws IOException
    {
        if (data.get(0) == null) {
            throw new NullPointerException("null value for (non-nullable) string field 'biginteger' of record com.linkedin.avro.fastserde.generated.avro.StringableRecord");
        }
        (encoder).writeString(((BigInteger) data.get(0)).toString());
        serialize_StringableRecord0(data, (encoder), (customization));
        serialize_StringableRecord1(data, (encoder), (customization));
        serialize_StringableRecord2(data, (encoder), (customization));
        serialize_StringableRecord3(data, (encoder), (customization));
        serialize_StringableRecord4(data, (encoder), (customization));
    }

    @SuppressWarnings("unchecked")
    private void serialize_StringableRecord0(StringableRecord data, Encoder encoder, DatumWriterCustomization customization)
        throws IOException
    {
        if (data.get(1) == null) {
            throw new NullPointerException("null value for (non-nullable) string field 'bigdecimal' of record com.linkedin.avro.fastserde.generated.avro.StringableRecord");
        }
        (encoder).writeString(((BigDecimal) data.get(1)).toString());
        if (data.get(2) == null) {
            throw new NullPointerException("null value for (non-nullable) string field 'uri' of record com.linkedin.avro.fastserde.generated.avro.StringableRecord");
        }
        (encoder).writeString(((URI) data.get(2)).toString());
    }

    @SuppressWarnings("unchecked")
    private void serialize_StringableRecord1(StringableRecord data, Encoder encoder, DatumWriterCustomization customization)
        throws IOException
    {
        if (data.get(3) == null) {
            throw new NullPointerException("null value for (non-nullable) string field 'url' of record com.linkedin.avro.fastserde.generated.avro.StringableRecord");
        }
        (encoder).writeString(((URL) data.get(3)).toString());
        if (data.get(4) == null) {
            throw new NullPointerException("null value for (non-nullable) string field 'file' of record com.linkedin.avro.fastserde.generated.avro.StringableRecord");
        }
        (encoder).writeString(((File) data.get(4)).toString());
    }

    @SuppressWarnings("unchecked")
    private void serialize_StringableRecord2(StringableRecord data, Encoder encoder, DatumWriterCustomization customization)
        throws IOException
    {
        List<URL> urlArray0 = ((List<URL> ) data.get(5));
        (encoder).writeArrayStart();
        if ((urlArray0 == null)||urlArray0 .isEmpty()) {
            (encoder).setItemCount(0);
        } else {
            (encoder).setItemCount(urlArray0 .size());
            for (int counter0 = 0; (counter0 <urlArray0 .size()); counter0 ++) {
                (encoder).startItem();
                (encoder).writeString(urlArray0 .get(counter0).toString());
            }
        }
        (encoder).writeArrayEnd();
        Map<URL, BigInteger> urlMap0 = ((Map<URL, BigInteger> ) data.get(6));
        (customization).getCheckMapTypeFunction().apply(urlMap0);
        (encoder).writeMapStart();
        if ((urlMap0 == null)||urlMap0 .isEmpty()) {
            (encoder).setItemCount(0);
        } else {
            (encoder).setItemCount(urlMap0 .size());
            for (URL key0 : ((Map<URL, BigInteger> ) urlMap0).keySet()) {
                (encoder).startItem();
                String keyString0 = key0 .toString();
                (encoder).writeString(keyString0);
                (encoder).writeString(((BigInteger) urlMap0 .get(key0)).toString());
            }
        }
        (encoder).writeMapEnd();
    }

    @SuppressWarnings("unchecked")
    private void serialize_StringableRecord3(StringableRecord data, Encoder encoder, DatumWriterCustomization customization)
        throws IOException
    {
        StringableSubRecord subRecord0 = ((StringableSubRecord) data.get(7));
        serializeStringableSubRecord0(subRecord0, (encoder), (customization));
        AnotherSubRecord subRecordWithSubRecord0 = ((AnotherSubRecord) data.get(8));
        serializeAnotherSubRecord0(subRecordWithSubRecord0, (encoder), (customization));
    }

    @SuppressWarnings("unchecked")
    public void serializeStringableSubRecord0(StringableSubRecord data, Encoder encoder, DatumWriterCustomization customization)
        throws IOException
    {
        if (data.get(0) == null) {
            throw new NullPointerException("null value for (non-nullable) string field 'uriField' of record com.linkedin.avro.fastserde.generated.avro.StringableSubRecord");
        }
        (encoder).writeString(((URI) data.get(0)).toString());
        serialize_StringableSubRecord0(data, (encoder), (customization));
    }

    @SuppressWarnings("unchecked")
    private void serialize_StringableSubRecord0(StringableSubRecord data, Encoder encoder, DatumWriterCustomization customization)
        throws IOException
    {
        Object nullStringIntUnion0 = ((Object) data.get(1));
        if (nullStringIntUnion0 == null) {
            (encoder).writeIndex(0);
            (encoder).writeNull();
        } else {
            if (nullStringIntUnion0 instanceof CharSequence) {
                (encoder).writeIndex(1);
                if (((CharSequence) nullStringIntUnion0) instanceof Utf8) {
                    (encoder).writeString(((Utf8)((CharSequence) nullStringIntUnion0)));
                } else {
                    (encoder).writeString(((CharSequence) nullStringIntUnion0).toString());
                }
            } else {
                if (nullStringIntUnion0 instanceof Integer) {
                    (encoder).writeIndex(2);
                    (encoder).writeInt(((Integer) nullStringIntUnion0));
                }
            }
        }
    }

    @SuppressWarnings("unchecked")
    public void serializeAnotherSubRecord0(AnotherSubRecord data, Encoder encoder, DatumWriterCustomization customization)
        throws IOException
    {
        StringableSubRecord subRecord1 = ((StringableSubRecord) data.get(0));
        serializeStringableSubRecord0(subRecord1, (encoder), (customization));
    }

    @SuppressWarnings("unchecked")
    private void serialize_StringableRecord4(StringableRecord data, Encoder encoder, DatumWriterCustomization customization)
        throws IOException
    {
        String stringUnion0 = ((String) data.get(9));
        if (stringUnion0 == null) {
            (encoder).writeIndex(0);
            (encoder).writeNull();
        } else {
            (encoder).writeIndex(1);
            (encoder).writeString(((String) stringUnion0).toString());
        }
    }

}
