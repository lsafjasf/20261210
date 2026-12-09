#include <stdio.h>

extern int failures;
extern int checks;

void run_unit_tests(void);
void run_scanner_tests(void);
void run_fuzz_tests(void);

int main(void) {
    run_unit_tests();
    run_scanner_tests();
    run_fuzz_tests();
    printf("checks=%d failures=%d\n", checks, failures);
    return failures == 0 ? 0 : 1;
}
