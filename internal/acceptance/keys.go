package acceptance

import "fmt"

func ChaosKey(index int) []byte {
	return []byte(fmt.Sprintf("chaos-key-%07d", index))
}

func PerformanceKey(index int) []byte {
	return []byte(fmt.Sprintf("key-%07d", index))
}

func DeterministicValue(index, size int) []byte {
	prefix := fmt.Sprintf("value-%07d-", index)
	value := make([]byte, size)
	copy(value, prefix)
	for i := len(prefix); i < size; i++ {
		value[i] = 'x'
	}
	return value
}

func ParseKeyIndex(key []byte, prefix string) (int, bool) {
	var index int
	_, err := fmt.Sscanf(string(key), prefix+"%d", &index)
	return index, err == nil
}
