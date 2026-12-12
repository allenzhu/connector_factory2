import java.io.StringReader;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Path;
import java.util.Arrays;
import javax.xml.stream.XMLInputFactory;
import javax.xml.stream.XMLStreamConstants;

public final class ActivationProbe {
    public static void main(String[] libraryPaths) throws Exception {
        URL[] urls = new URL[libraryPaths.length];
        for (int index = 0; index < libraryPaths.length; index++) {
            urls[index] = Path.of(libraryPaths[index]).toUri().toURL();
        }
        ClassLoader originalLoader = Thread.currentThread().getContextClassLoader();
        try (var loader = new URLClassLoader(urls, ClassLoader.getPlatformClassLoader())) {
            Thread.currentThread().setContextClassLoader(loader);
            exercise(loader);
        } finally {
            Thread.currentThread().setContextClassLoader(originalLoader);
        }
    }

    static void exercise(ClassLoader loader) throws Exception {
        Class<?> datatype = Class.forName("javax.xml.bind.DatatypeConverter", true, loader);
        Class<?> handlerType = Class.forName("javax.activation.DataHandler", true, loader);
        Class<?> xmlAttachment = Class.forName("javax.xml.bind.annotation.XmlAttachmentRef", true, loader);
        String encoded = (String) datatype.getMethod("printBase64Binary", byte[].class)
                .invoke(null, (Object) new byte[] {1, 2, 3});
        byte[] decoded = (byte[]) datatype.getMethod("parseBase64Binary", String.class).invoke(null, encoded);
        if (!Arrays.equals(decoded, new byte[] {1, 2, 3})) {
            throw new AssertionError("JAXB byte round trip mismatch");
        }
        Object handler = handlerType.getConstructor(Object.class, String.class)
                .newInstance("fixture", "text/plain");
        Object type = handlerType.getMethod("getContentType").invoke(handler);
        if (!"text/plain".equals(type)) {
            throw new AssertionError("Activation content type mismatch");
        }
        var reader = XMLInputFactory.newDefaultFactory().createXMLStreamReader(new StringReader("<fixture/>"));
        try {
            if (reader.nextTag() != XMLStreamConstants.START_ELEMENT || !"fixture".equals(reader.getLocalName())) {
                throw new AssertionError("StAX fixture XML mismatch");
            }
        } finally {
            reader.close();
        }
        System.out.println("JAXB: " + datatype.getProtectionDomain().getCodeSource().getLocation());
        System.out.println("Activation: " + handlerType.getProtectionDomain().getCodeSource().getLocation());
        System.out.println("JAXB annotation: " + xmlAttachment.getProtectionDomain().getCodeSource().getLocation());
        System.out.println("StAX module: " + XMLInputFactory.class.getModule().getName());
        System.out.println("JAXB base64, Activation content type and JDK StAX checks passed");
    }
}
