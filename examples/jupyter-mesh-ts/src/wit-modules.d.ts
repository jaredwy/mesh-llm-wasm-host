// StarlingMonkey runtime Web Platform globals available inside componentize-js.

declare const crypto: {
  getRandomValues<T extends Uint8Array>(array: T): T;
};

declare const performance: {
  now(): number;
};

declare class TextEncoder {
  encode(input?: string): Uint8Array;
}

declare class TextDecoder {
  decode(input?: Uint8Array): string;
}

interface SymbolConstructor {
  readonly dispose: unique symbol;
}
