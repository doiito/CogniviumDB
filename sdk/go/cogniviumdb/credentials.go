package cogniviumdb

const (
	minimumBearerBytes = 8
	maximumBearerBytes = 16 * 1024
)

func validBearerCredential(value string) bool {
	if len(value) < minimumBearerBytes || len(value) > maximumBearerBytes {
		return false
	}
	for index := 0; index < len(value); index++ {
		current := value[index]
		alpha := current >= 'a' && current <= 'z' || current >= 'A' && current <= 'Z'
		digit := current >= '0' && current <= '9'
		punctuation := current == '-' || current == '.' || current == '_' || current == '~' || current == '+' || current == '/'
		if !alpha && !digit && !punctuation {
			return false
		}
	}
	return true
}
