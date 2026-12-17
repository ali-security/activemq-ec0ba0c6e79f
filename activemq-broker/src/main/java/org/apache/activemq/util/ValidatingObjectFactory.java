package org.apache.activemq.util;

import java.io.IOException;

public final class ValidatingObjectFactory implements FactoryFinder.ObjectFactory {

    private final FactoryFinder.ObjectFactory delegate;

    ValidatingObjectFactory(FactoryFinder.ObjectFactory delegate) {
        this.delegate = delegate;
    }

    public static synchronized void install() {
        FactoryFinder.ObjectFactory current = FactoryFinder.getObjectFactory();
        if (current != null && !(current instanceof ValidatingObjectFactory)) {
            FactoryFinder.setObjectFactory(new ValidatingObjectFactory(current));
        }
    }

    @Override
    public Object create(String path) throws IllegalAccessException, InstantiationException, IOException, ClassNotFoundException {
        validatePath(path);
        return delegate.create(path);
    }

    static void validatePath(String path) throws InstantiationException {
        if (path == null || path.indexOf('\\') >= 0) {
            throw new InstantiationException("Provided key may not contain path separators");
        }
        for (String segment : path.split("/", -1)) {
            if (segment.isEmpty() || ".".equals(segment) || "..".equals(segment)) {
                throw new InstantiationException("Provided key escapes the FactoryFinder configured directory");
            }
        }
    }
}
